;; ChronoChain - Temporal Orchestration Layer

;; Implements:
;;   - Temporal Proof of Stake (validator staking for execution commitments)
;;   - Scheduled job registry with execution windows

;; ============================================================
;; CONSTANTS
;; ============================================================

(define-constant CONTRACT-OWNER tx-sender)

(define-constant ERR-NOT-OWNER         (err u100))
(define-constant ERR-NOT-FOUND         (err u101))
(define-constant ERR-ALREADY-EXISTS    (err u102))
(define-constant ERR-INSUFFICIENT-STAKE (err u103))
(define-constant ERR-UNAUTHORIZED      (err u104))
(define-constant ERR-INVALID-WINDOW    (err u105))
(define-constant ERR-JOB-NOT-READY     (err u106))
(define-constant ERR-JOB-ALREADY-RUN   (err u107))
(define-constant ERR-INSUFFICIENT-CAPACITY (err u108))
(define-constant ERR-INVALID-AMOUNT    (err u109))

;; Minimum STX stake required to become a validator (in micro-STX)
(define-constant MIN-VALIDATOR-STAKE u1000000)

;; ============================================================
;; DATA MAPS & VARS
;; ============================================================

;; -- Validators --
;; Maps principal -> staked amount
(define-map validators
  { validator: principal }
  { stake: uint, active: bool }
)

;; Total STX staked across all validators
(define-data-var total-staked uint u0)

;; -- Scheduled Jobs --
;; job-id -> job details
(define-map jobs
  { job-id: uint }
  {
    owner:          principal,
    target:         principal,   ;; contract to call
    function-name:  (string-ascii 128),
    execute-after:  uint,        ;; block height (earliest execution)
    execute-before: uint,        ;; block height (deadline)
    assigned-validator: (optional principal),
    executed:       bool,
    recurring:      bool,        ;; true = reschedule after execution
    recur-interval: uint         ;; blocks between executions (0 = no recurrence)
  }
)

(define-data-var next-job-id uint u0)

;; -- Gas Futures --
;; buyer -> futures capacity units purchased
(define-map gas-futures
  { buyer: principal }
  { capacity: uint }
)

;; Price per capacity unit in micro-STX
(define-data-var capacity-unit-price uint u500)

;; -- Time Oracle --
;; Named temporal event -> block height trigger
(define-map oracle-events
  { event-name: (string-ascii 64) }
  { trigger-block: uint, triggered: bool }
)

;; ============================================================
;; PRIVATE HELPERS
;; ============================================================

(define-private (is-owner)
  (is-eq tx-sender CONTRACT-OWNER)
)

(define-private (is-active-validator (v principal))
  (match (map-get? validators { validator: v })
    entry (get active entry)
    false
  )
)

(define-private (next-id)
  (let ((id (var-get next-job-id)))
    (var-set next-job-id (+ id u1))
    id
  )
)

;; ============================================================
;; VALIDATOR STAKING (Temporal Proof of Stake)
;; ============================================================

;; Register as a validator by staking STX
(define-public (stake-as-validator (amount uint))
  (begin
    (asserts! (>= amount MIN-VALIDATOR-STAKE) ERR-INSUFFICIENT-STAKE)
    (try! (stx-transfer? amount tx-sender (as-contract tx-sender)))
    (match (map-get? validators { validator: tx-sender })
      existing
        (map-set validators
          { validator: tx-sender }
          { stake: (+ (get stake existing) amount), active: true }
        )
      (map-set validators
        { validator: tx-sender }
        { stake: amount, active: true }
      )
    )
    (var-set total-staked (+ (var-get total-staked) amount))
    (ok true)
  )
)

;; Withdraw stake and deactivate validator status
(define-public (unstake-validator (amount uint))
  (let (
    (entry (unwrap! (map-get? validators { validator: tx-sender }) ERR-NOT-FOUND))
    (current-stake (get stake entry))
  )
    (asserts! (>= current-stake amount) ERR-INSUFFICIENT-STAKE)
    (try! (as-contract (stx-transfer? amount tx-sender tx-sender)))
    (map-set validators
      { validator: tx-sender }
      {
        stake:  (- current-stake amount),
        active: (> (- current-stake amount) u0)
      }
    )
    (var-set total-staked (- (var-get total-staked) amount))
    (ok true)
  )
)

;; Read-only: get validator info
(define-read-only (get-validator (v principal))
  (map-get? validators { validator: v })
)

;; ============================================================
;; JOB SCHEDULING
;; ============================================================

;; Schedule a new job
;; execute-after / execute-before are absolute block heights
(define-public (schedule-job
    (target         principal)
    (function-name  (string-ascii 128))
    (execute-after  uint)
    (execute-before uint)
    (recurring      bool)
    (recur-interval uint)
  )
  (let ((job-id (next-id)))
    (asserts! (< execute-after execute-before) ERR-INVALID-WINDOW)
    (map-set jobs
      { job-id: job-id }
      {
        owner:              tx-sender,
        target:             target,
        function-name:      function-name,
        execute-after:      execute-after,
        execute-before:     execute-before,
        assigned-validator: none,
        executed:           false,
        recurring:          recurring,
        recur-interval:     recur-interval
      }
    )
    (ok job-id)
  )
)

;; A validator claims a job (assigns themselves)
(define-public (claim-job (job-id uint))
  (let ((job (unwrap! (map-get? jobs { job-id: job-id }) ERR-NOT-FOUND)))
    (asserts! (is-active-validator tx-sender) ERR-UNAUTHORIZED)
    (asserts! (not (get executed job)) ERR-JOB-ALREADY-RUN)
    (map-set jobs
      { job-id: job-id }
      (merge job { assigned-validator: (some tx-sender) })
    )
    (ok true)
  )
)

;; Mark a job as executed; if recurring, reschedule automatically
(define-public (execute-job (job-id uint))
  (let (
    (job        (unwrap! (map-get? jobs { job-id: job-id }) ERR-NOT-FOUND))
    (cur-block  block-height)
  )
    ;; Only the assigned validator may mark execution
    (asserts!
      (is-eq (some tx-sender) (get assigned-validator job))
      ERR-UNAUTHORIZED
    )
    (asserts! (not (get executed job)) ERR-JOB-ALREADY-RUN)
    (asserts! (>= cur-block (get execute-after job)) ERR-JOB-NOT-READY)
    (asserts! (<= cur-block (get execute-before job)) ERR-INVALID-WINDOW)

    ;; Mark current job as executed
    (map-set jobs
      { job-id: job-id }
      (merge job { executed: true })
    )

    ;; Reschedule if recurring
    (if (and (get recurring job) (> (get recur-interval job) u0))
      (let ((new-id (next-id))
            (interval (get recur-interval job)))
        (map-set jobs
          { job-id: new-id }
          {
            owner:              (get owner job),
            target:             (get target job),
            function-name:      (get function-name job),
            execute-after:      (+ cur-block interval),
            execute-before:     (+ cur-block interval interval),
            assigned-validator: none,
            executed:           false,
            recurring:          true,
            recur-interval:     interval
          }
        )
        (ok new-id)
      )
      (ok job-id)
    )
  )
)

;; Cancel an unexecuted job (owner only)
(define-public (cancel-job (job-id uint))
  (let ((job (unwrap! (map-get? jobs { job-id: job-id }) ERR-NOT-FOUND)))
    (asserts! (is-eq tx-sender (get owner job)) ERR-UNAUTHORIZED)
    (asserts! (not (get executed job)) ERR-JOB-ALREADY-RUN)
    (map-delete jobs { job-id: job-id })
    (ok true)
  )
)

;; Read-only: fetch job details
(define-read-only (get-job (job-id uint))
  (map-get? jobs { job-id: job-id })
)

;; ============================================================
;; GAS FUTURES MARKET
;; ============================================================

;; Buy execution capacity units at the current unit price
(define-public (buy-capacity (units uint))
  (let (
    (price      (var-get capacity-unit-price))
    (total-cost (* units price))
  )
    (asserts! (> units u0) ERR-INVALID-AMOUNT)
    (try! (stx-transfer? total-cost tx-sender (as-contract tx-sender)))
    (match (map-get? gas-futures { buyer: tx-sender })
      existing
        (map-set gas-futures
          { buyer: tx-sender }
          { capacity: (+ (get capacity existing) units) }
        )
      (map-set gas-futures
        { buyer: tx-sender }
        { capacity: units }
      )
    )
    (ok units)
  )
)

;; Consume capacity units when submitting a job (internal use pattern)
(define-public (consume-capacity (units uint))
  (let ((entry (unwrap! (map-get? gas-futures { buyer: tx-sender }) ERR-NOT-FOUND)))
    (asserts! (>= (get capacity entry) units) ERR-INSUFFICIENT-CAPACITY)
    (map-set gas-futures
      { buyer: tx-sender }
      { capacity: (- (get capacity entry) units) }
    )
    (ok true)
  )
)

;; Admin: update the capacity unit price
(define-public (set-capacity-price (new-price uint))
  (begin
    (asserts! (is-owner) ERR-NOT-OWNER)
    (asserts! (> new-price u0) ERR-INVALID-AMOUNT)
    (var-set capacity-unit-price new-price)
    (ok new-price)
  )
)

;; Read-only: get capacity balance for a buyer
(define-read-only (get-capacity (buyer principal))
  (map-get? gas-futures { buyer: buyer })
)

;; Read-only: get current capacity unit price
(define-read-only (get-capacity-price)
  (var-get capacity-unit-price)
)

;; ============================================================
;; TIME ORACLE NETWORK
;; ============================================================

;; Admin registers a named temporal event with a future trigger block
(define-public (register-oracle-event
    (event-name   (string-ascii 64))
    (trigger-block uint)
  )
  (begin
    (asserts! (is-owner) ERR-NOT-OWNER)
    (asserts! (> trigger-block block-height) ERR-INVALID-WINDOW)
    (map-set oracle-events
      { event-name: event-name }
      { trigger-block: trigger-block, triggered: false }
    )
    (ok true)
  )
)

;; Any active validator can mark an oracle event as triggered
;; once the trigger block has passed
(define-public (trigger-oracle-event (event-name (string-ascii 64)))
  (let ((event (unwrap! (map-get? oracle-events { event-name: event-name }) ERR-NOT-FOUND)))
    (asserts! (is-active-validator tx-sender) ERR-UNAUTHORIZED)
    (asserts! (not (get triggered event)) ERR-JOB-ALREADY-RUN)
    (asserts! (>= block-height (get trigger-block event)) ERR-JOB-NOT-READY)
    (map-set oracle-events
      { event-name: event-name }
      (merge event { triggered: true })
    )
    (ok true)
  )
)

;; Read-only: check oracle event state
(define-read-only (get-oracle-event (event-name (string-ascii 64)))
  (map-get? oracle-events { event-name: event-name })
)

;; ============================================================
;; ADMIN UTILITIES
;; ============================================================

;; Read-only: total STX staked in the system
(define-read-only (get-total-staked)
  (var-get total-staked)
)

;; Read-only: next job id counter
(define-read-only (get-next-job-id)
  (var-get next-job-id)
)
