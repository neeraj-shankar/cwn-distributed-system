# Common API Design and Management 

## API Traffic Management

### Expectations
The interviewer is usually testing:
* How you think under load
* Graceful degradation
* Traffic management
* Reliability vs availability tradeoffs
* Scalability thinking without simply “adding more servers”

---

### Scenario
Your API can handle:
* **100 concurrent requests**
* But suddenly **200 requests arrive**
* Constraint: **cannot increase system resources**

So the solution is about **controlling, buffering, prioritizing, or rejecting traffic intelligently**.

---

### Good Interview Answer Structure
You can answer in layers:
1. Protect the system
2. Queue excess traffic
3. Reduce processing pressure
4. Degrade gracefully
5. Improve architecture

---

#### 1. Apply Rate Limiting / Throttling

First protection layer: If API capacity is 100 concurrent requests, we should prevent uncontrolled overload.

- Techniques:
    * Token Bucket
    * Leaky Bucket
    * Fixed Window
    * Sliding Window

- Example:
    * Allow only 100 active requests
    * Remaining 100:
        * wait
        * retry later
        * receive HTTP 429

- Example response:
```http
429 Too Many Requests
Retry-After: 5
```

- This prevents:
    * CPU exhaustion
    * Thread starvation
    * DB overload
    * cascading failures

---

#### 2. Use Queueing (Most Important Answer)

- Instead of rejecting immediately:
    * process first 100 requests
    * place remaining 100 into queue

- Common tools:
    * Kafka
    * RabbitMQ
    * SQS
    * Redis Queue
    * Celery Queue

- Architecture:
```text
Client -> API Gateway -> Queue -> Workers -> DB
```

- Benefits:
    * smooth traffic spikes
    * backpressure handling
    * system stability
---

#### 3. Backpressure Mechanism

- If downstream systems are overloaded:
    * stop accepting more work temporarily
    * slow producers

- Example:
```text
If queue size > threshold:
    reject new requests
```
This prevents total collapse.
---

#### 4. Async Processing
- If request does not need immediate response:

- Instead of:
```text
Client waits until task completes
```

- Use:
```text
Accepted request -> process asynchronously
```

- Return:
```http
202 Accepted
```

- Client can later poll status.

- Very useful for:
    * report generation
    * emails
    * video processing
    * ML jobs
    * payment reconciliation
---

#### 5. Circuit Breaker Pattern
- If downstream dependency becomes slow:

- Example:
    * DB overloaded
    * external service timeout

- Then:
    * temporarily stop calls
    * fail fast
    * return fallback response

- Prevents thread pool exhaustion.

- Popular libraries:
    * Resilience4j
    * Hystrix
    * Envoy
---

#### 6. Graceful Degradation

Disable non-essential features temporarily.

- Example: Instead of full response:
```json
{
  "user": "...",
  "recommendations": []
}
```

- Skip expensive operations like:
    * recommendations
    * analytics
    * heavy joins
    * external API calls

- **Core API still survives.**
---

# 7. Prioritization

Not all requests are equally important.

You can prioritize:

* premium users
* payment APIs
* write operations
* health-critical requests

Low priority traffic can:

* wait longer
* get cached responses
* be rejected first

---

# 8. Caching

Reduce pressure on backend.

Use:

* Redis
* CDN
* in-memory cache

If many requests ask same data:

```text
DB hit once
Cache serves remaining requests
```

Huge improvement under spikes.

---

# 9. Concurrency Control

If using Python/Django:

You may discuss:

* worker limits
* async I/O
* connection pooling
* semaphore limits

Example:

```python
semaphore = asyncio.Semaphore(100)
```

Only 100 active tasks allowed.

---

# Strong Interview-Level Answer (Concise Version)

A good production approach would be to protect the API using rate limiting and backpressure so the system does not crash under overload. Since the API supports only 100 concurrent requests, I would process the first 100 and place remaining requests into a queue like Kafka or RabbitMQ for asynchronous handling. If queue size becomes too large, I would gracefully reject requests using HTTP 429 or 503 responses. I would also use caching, async processing, circuit breakers, and graceful degradation to reduce system pressure while keeping critical functionality available.

---

# What Interviewers Love Hearing

Keywords that stand out:

* Backpressure
* Queueing
* Graceful degradation
* Fail fast
* Async processing
* Load shedding
* Circuit breaker
* Rate limiting
* Retry strategy
* Idempotency

---

# Advanced Follow-up They May Ask

## “What if requests cannot wait?”

Then discuss:

* load shedding
* priority queues
* rejecting low-priority traffic
* timeout strategy

---

## “What if queue becomes full?”

Options:

* dead letter queue
* reject requests
* autoscaling (if allowed)
* partial processing
* retry with exponential backoff

---

## “How do Netflix/Uber handle this?”

They heavily use:

* rate limiting
* service mesh
* adaptive concurrency
* queueing
* circuit breakers
* bulkheads
* caching layers

---

# One Important Real-World Insight

Never allow unlimited waiting.

Bad system:

```text
200 requests arrive
all wait forever
threads blocked
system dies
```

Good system:

```text
Accept only what system can safely process
```

That is the core principle of resilient backend systems.
