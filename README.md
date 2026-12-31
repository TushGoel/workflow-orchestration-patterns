# workflow-orchestration-patterns

![CI](https://github.com/TushGoel/workflow-orchestration-patterns/actions/workflows/ci.yml/badge.svg)
![TypeScript](https://img.shields.io/badge/TypeScript-CDK-blue)
![Python](https://img.shields.io/badge/python-3.11%2B-blue)
![Tests](https://img.shields.io/badge/tests-32%20passing-brightgreen)
![License](https://img.shields.io/badge/license-MIT-green)

Patterns for durable workflow orchestration — a TypeScript CDK stack and Python resilience primitives.

Built around the principle: **distributed systems fail. Design for failure from day one.**

These patterns target CI/CD and data platforms, where a single unhandled failure in an orchestration workflow can cascade into downstream failures.

---

## What's In Here

| Layer | Language | What It Demonstrates |
|-------|----------|---------------------|
| `cdk/` | **TypeScript** | AWS CDK stack: Step Functions + SQS + Lambda + DynamoDB + CloudWatch |
| `python/patterns/retry.py` | Python | Exponential backoff with jitter — prevents thundering herd |
| `python/patterns/circuit_breaker.py` | Python | Circuit breaker — prevents cascading failures |
| `python/patterns/dlq_consumer.py` | Python | DLQ consumer with backoff (reprocess / requeue / discard outcomes) + bulkhead per workflow type |
| `python/patterns/slot_coordinator.py` | Python | Slot coordinator — caps concurrent deployments; extra callers wait for a slot (in-memory semaphore) |
| `python/patterns/rollback_monitor.py` | Python | Rollback trigger + polling monitor (completed / failed / timed out) |

The Python modules are standalone libraries with unit tests. The CDK stack's Lambdas do not import them.

```
cdk/
  bin/app.ts                         # instantiates the stack for dev, staging, prod
  lib/deployment-pipeline-stack.ts   # SQS + DLQ, Step Functions, 4 Lambdas, DynamoDB, alarms
  cdk.json
python/
  patterns/   retry.py · circuit_breaker.py · dlq_consumer.py · slot_coordinator.py · rollback_monitor.py
  tests/      pytest suite
```

---

## The Problem → Solution → Impact

| | |
|---|---|
| **Problem** | Distributed workflows fail in unpredictable ways: transient errors, downstream outages, partial failures in operations that exceed Lambda's 15-minute limit. Ad-hoc retry logic is inconsistent; missing circuit breakers cause cascading failures; Lambda chains lose state on timeout for operations exceeding 15 minutes. |
| **Solution** | Durable workflow execution via Step Functions (state is kept outside the Lambdas; per-state retry policies), an SQS dead-letter queue, and unit-tested resilience primitives for service calls. |
| **What's here** | The CDK stack shows durable execution with per-stage retries, a health-check branch to rollback, an SQS DLQ and alarms. The Python primitives are unit-tested (32 tests). |

---

## System Design

```mermaid
graph TD
    A[SQS Queue<br/>standard queue · 3 receives → DLQ] --> DLQ[SQS DLQ<br/>14-day retention]
    X[StartExecution<br/>not wired to the queue] -.-> B

    subgraph SFN ["Step Functions State Machine — Durable Execution, 1h timeout"]
        B[Validate<br/>Lambda service errors: up to 6 retries, 2s ×2<br/>TooManyRequests: up to 3 retries, 2s→4s→8s] --> C[Deploy<br/>TaskFailed: up to 2 retries, 10s→20s]
        C --> D[Verify]
        D --> E{$.passed == true?}
        E -->|yes| F[Succeed]
        E -->|otherwise| G[Rollback]
        G --> H[Fail]
        B -.->|retries exhausted, no Catch| XF[Execution fails]
        C -.->|retries exhausted, no Catch| XF
    end

    T[(DynamoDB state table<br/>provisioned, not used by the inline Lambdas)]

    subgraph CW ["CloudWatch Alarms — no alarm actions configured"]
        K[DLQ visible messages ≥ 1]
        L[ExecutionsFailed Sum ≥ 5 per 5 min<br/>for 3 consecutive periods]
    end
    DLQ -.-> K

    subgraph PY ["Python Resilience Layer — standalone, not used by the stack"]
        I[retry decorator<br/>exponential backoff + jitter]
        J[circuit breaker<br/>CLOSED → OPEN → HALF_OPEN]
        M[DLQ consumer · bulkhead]
        N[slot coordinator]
        O[rollback monitor]
    end
```

Every task also carries the CDK default retry for Lambda service errors (`Lambda.ServiceException`, `Lambda.AWSLambdaException`, `Lambda.SdkClientException`, `Lambda.ClientExecutionTimeoutException`: up to 6 retries, 2s, ×2). Retriers are evaluated in order, so on Validate that default matches `Lambda.ServiceException` before the explicit 3-retry rule does.

---

## CDK Stack (TypeScript)

The `DeploymentPipelineStack` provisions a complete deployment pipeline with a single CDK command:

```typescript
// bin/app.ts — one stack per environment
for (const env of ['dev', 'staging', 'prod'] as const) {
  new DeploymentPipelineStack(app, `DeploymentPipeline-${env}`, {
    environment: env,
    env: {
      account: process.env.CDK_DEFAULT_ACCOUNT,
      region: process.env.CDK_DEFAULT_REGION ?? 'us-east-1',
    },
    tags: { Environment: env, Project: 'workflow-orchestration-patterns' },
  });
}
```

**What it creates:**

| Resource | Configuration |
|----------|--------------|
| SQS Queue | Standard queue; messages move to the DLQ after 3 receives; DLQ keeps them 14 days. Nothing in the stack consumes the queue or starts the state machine from it. |
| Step Functions | Durable state machine, 1-hour timeout, X-Ray tracing, ERROR-level logs to CloudWatch Logs |
| DynamoDB | PAY_PER_REQUEST, PITR enabled in prod, TTL attribute. Provisioned and granted to the Lambda role, but the inline Lambdas don't read or write it. |
| Lambda (×4) | Validate → Deploy → Verify → Rollback. Inline Python placeholders that return fixed payloads. Verify always returns `passed: True`, so the Rollback branch is not reached as written. Shared role: basic execution + 4 DynamoDB actions on the table. |
| CloudWatch Alarms | DLQ visible messages ≥ 1 (1 period) · `ExecutionsFailed` Sum ≥ 5 per 5 min for 3 consecutive periods. No alarm actions are configured. |

Note: the Lambdas use `Code.fromInline`. CloudFormation saves inline code in a file named `index`, so each handler is `index.handler`.

**Deploy:**

```bash
cd cdk
npm install
npx cdk synth                            # render CloudFormation locally
npx cdk deploy DeploymentPipeline-dev    # requires AWS credentials and a bootstrapped account
```

---

## Python: Retry with Exponential Backoff

```python
from python.patterns.retry import retry, RetryableError

@retry(
    max_attempts=3,
    base_delay=1.0,    # seconds
    backoff_rate=2.0,  # waits ~1s then ~2s between the 3 attempts
    max_delay=30.0,    # cap at 30s regardless of backoff
    jitter=True,       # ±50% jitter prevents thundering herd
    exceptions=(RetryableError, ConnectionError),
)
def call_downstream_service(request_id: str) -> dict:
    # transient failures retry automatically
    ...
```

**Why jitter matters:** Without jitter, all retrying clients wake up at exactly the same moment and overwhelm a recovering service. Jitter spreads the load.

---

## Python: Circuit Breaker

```python
from python.patterns.circuit_breaker import CircuitBreaker, CircuitBreakerOpenError

breaker = CircuitBreaker(
    failure_threshold=5,      # open after 5 consecutive failures
    recovery_timeout=30.0,    # probe recovery after 30s
    success_threshold=2,      # 2 successes in HALF_OPEN to close
    name="payment-service",
)

try:
    result = breaker.call(payment_service.charge, amount=100)
except CircuitBreakerOpenError:
    # Fast-fail — don't wait for timeout, return fallback immediately
    result = use_fallback()
```

**State transitions:**

```
        5 consecutive failures               30s since last failure
CLOSED ───────────────────────► OPEN ───────────────────────────► HALF_OPEN
  ▲                               ▲                                   │
  │                               │      any failure                  │
  │                               └───────────────────────────────────┤
  │                     2 successes                                   │
  └───────────────────────────────────────────────────────────────────┘
```

A success in CLOSED resets the failure count. In OPEN, calls raise `CircuitBreakerOpenError` without calling the function.

---

## Running Tests

```bash
# Python tests
pip install pytest
pytest python/tests/ -v

# TypeScript typecheck and CloudFormation synth (no AWS credentials needed)
cd cdk && npm install && npx tsc --noEmit && npx cdk synth --quiet
```

The CDK app is compiled with TypeScript 7 (`tsc`) and run as plain JavaScript, so it needs no `ts-node`. CI runs the typecheck and the synth on Node 24.

---

## Part of the Agentic Infrastructure Stack

| Repo | What it is |
|------|-----------|
| **[production-mcp-server](https://github.com/TushGoel/production-mcp-server)** | Identity, Cedar policy, single-use approvals and a hash-chained audit log around MCP tool calls (Python) |
| **[agent-eval-framework](https://github.com/TushGoel/agent-eval-framework)** | Agent evaluation: accuracy, baseline regression checks, CI gate (Python) |
| **[agent-observability](https://github.com/TushGoel/agent-observability)** | Per-run record of model calls, tool calls, eval scores and estimated cost (Python) |
| **[agent-sop-framework](https://github.com/TushGoel/agent-sop-framework)** | Define and run Standard Operating Procedures for AI agents (Python) |
| **[llm-orchestration](https://github.com/TushGoel/llm-orchestration)** | LLM gateway: failover and round-robin routing, similarity cache, RAG injection (Python) |
| **[rag-patterns](https://github.com/TushGoel/rag-patterns)** | Retrieval: multimodal ingestion, chunking, hybrid search, role-filtered retrieval, evaluation (Python) |
| **[iam-policy-scanner](https://github.com/TushGoel/iam-policy-scanner)** | Scanner that flags over-permissive IAM policies, with SARIF output (Go) |
| **[platform-observability](https://github.com/TushGoel/platform-observability)** | SLO and error-budget tracking, burn-rate alerts, tracing and metrics (Python) |
| **[kafka-patterns](https://github.com/TushGoel/kafka-patterns)** | Kafka producer and consumer patterns and LLM inference telemetry, with simulated clients (Python, Go) |
| **[terraform-patterns](https://github.com/TushGoel/terraform-patterns)** | Terraform modules, remote state with locking, CI/CD gates with production approval |
| **[workflow-orchestration-patterns](https://github.com/TushGoel/workflow-orchestration-patterns)** | ← You are here: CDK stack (Step Functions, SQS, Lambda, DynamoDB) and Python resilience primitives (TypeScript, Python) |

---

## License

MIT
