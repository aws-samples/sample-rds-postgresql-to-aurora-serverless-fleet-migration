# RDS PostgreSQL to Amazon Aurora Serverless Migration Pipeline

Automated, fleet-scale migration of Amazon RDS for PostgreSQL instances to Amazon Aurora
Serverless using the native Aurora read replica promotion path, orchestrated with AWS Step
Functions. The pipeline migrates an entire Region's fleet in risk-ordered tiers, with
approval gates, a circuit breaker, post-cutover health checks, and automatic rollback to the
source RDS instance.

> Promotion of the Aurora read replica is a native Amazon Aurora capability. The value this
> project adds is the orchestration around it: fleet discovery, tiering, batching, approvals,
> health checks, and rollback at scale.

## Architecture

Two AWS CDK stacks:

- **MigrationPipelineStack** - the per-tenant migration state machine (one database at a
  time) plus its Lambda functions, running in a private, isolated VPC with interface VPC
  endpoints (RDS, SSM, SNS, CloudWatch, Step Functions, Secrets Manager, STS). No public
  internet access.
- **FleetControllerStack** - the Region-level orchestrator: a DynamoDB fleet manifest, the
  discovery/batching/gating Lambdas, and a fleet-controller state machine that drives the
  per-tenant state machine tier by tier.

Supporting services: AWS Lambda (pipeline steps), Amazon DynamoDB (fleet manifest and
per-tenant status), AWS Systems Manager Parameter Store (per-tenant endpoint/config), and
Amazon SNS (success, failure, and approval notifications).

### Per-tenant migration flow

1. Validate the source (PostgreSQL engine, major version, automated backups, availability,
   multi-AZ subnet group).
2. Migrate the parameter group to an Aurora-compatible cluster parameter group.
3. Create an Aurora read replica of the source RDS instance and add a serverless instance.
4. Poll until the replica is available, then wait at an approval gate (unless autoApprove).
5. Drain connections, run a final readiness check, and promote the replica (cutover).
6. Reset sequences, flip the application endpoint in Parameter Store, create a reader
   instance, optionally set up DMS reverse CDC (critical tenants), and warm up the cluster.
7. Run post-cutover health checks; on failure, roll the application endpoint back to RDS.

### Fleet tiers

Databases are classified automatically during discovery:

- **Tier 1** - staging/dev (canary)
- **Tier 2** - low-traffic production (small instances)
- **Tier 3** - medium-traffic production
- **Tier 4** - high-traffic / critical (large or Multi-AZ instances)

Between tiers a gate decides whether to proceed (Tier 1 to 2 auto-advances on full success,
Tier 2 to 3 requires manual approval, Tier 3 to 4 auto-advances under a configurable failure
threshold). Within a tier, databases migrate in parallel up to a per-tier concurrency limit,
and a circuit breaker halts the Region if failures mount.

## Repository layout

```
rds-aurora-migration-pipeline/
  bin/app.ts                      CDK app entry (both stacks)
  lib/
    migration-pipeline-stack.ts   Per-tenant state machine + Lambdas + VPC
    fleet-controller-stack.ts     Fleet manifest (DynamoDB) + controller state machine
  lambda/
    01_validate ... 16_cleanup_rds, 17_wal_lsn_gate   Per-tenant step handlers (Python)
    fleet/                         discover_region, load_manifest, dispatch_batch,
                                   monitor_batch, tier_gate
    shared/                        shared constants
    layers/psycopg2/               PostgreSQL driver Lambda layer (build before deploy; see note below)
  scripts/
    deploy-pipeline.sh             Interactive VPC/subnet selection + CDK deploy
    discover_fleet.py              Scan a Region, size ACUs, assign tiers, seed manifest
    seed_manifest.py               Seed DynamoDB from a manifest JSON
    run-fleet.sh                   Start + live-monitor the fleet controller
    monitor-fleet.sh               Attach to a running fleet execution
    run-simulation.sh              Dry-run / simulation harness
  config/region-config.json        Per-Region execution order and concurrency
  cdk.json, package.json, tsconfig.json
```

## Prerequisites

- AWS CLI, AWS CDK CLI, Node.js 18+, `jq`, and Python 3.12 (for the scripts).
- A private VPC with subnets across at least two Availability Zones in each target Region.
- IAM permissions to create Aurora clusters, RDS read replicas, Step Functions state
  machines, Lambda functions, DynamoDB tables, VPC endpoints, and related resources.

## Quick start

```bash
# 1. Install dependencies
npm install

# 2. Deploy both stacks into a Region (interactive VPC/subnet selection)
./scripts/deploy-pipeline.sh --region <region> --email <notification-email>

# 3. Discover the fleet and seed the manifest (dry run first)
python3 scripts/discover_fleet.py --region <region> --dry-run
python3 scripts/discover_fleet.py --region <region> --seed --exclude "test,sandbox"

# 4. Run the migration for a Region (validate first with --dry-run)
./scripts/run-fleet.sh --region <region> --dry-run
./scripts/run-fleet.sh --region <region>
```

Monitor a running execution:

```bash
./scripts/monitor-fleet.sh --region <region>
# or attach run-fleet.sh to an existing execution:
./scripts/run-fleet.sh --monitor-only "arn:aws:states:...:execution:..."
```

## Per-tenant state machine input

```json
{
  "clusterId": "tenant-prod",
  "region": "us-east-1",
  "sourceInstanceId": "tenant-prod-rds",
  "minACU": 2,
  "maxACU": 24,
  "subnetGroupName": "aurora-subnet-group",
  "securityGroupIds": ["sg-xxxxx"],
  "autoApprove": false,
  "rollbackPlan": "KEEP_RDS"
}
```

## Rollback

The baseline rollback keeps the source RDS instance available during cutover; if a
post-cutover health check regresses, the application endpoint in Parameter Store is reverted
to RDS. For critical tenants, an optional DMS reverse CDC task (Aurora to RDS) can narrow
data divergence; it requires a DMS replication instance to already exist in the Region.

## psycopg2 Lambda layer

The Lambda handlers connect to PostgreSQL using `psycopg2`, which is a platform-specific
binary. It is intentionally not committed to this repository, so `layers/psycopg2/` ships
without the binary and you must populate it once before your first deployment. The
`.gitignore` excludes `layers/psycopg2/python/`, and the CDK stack expects the layer asset at
`layers/psycopg2/` (see `lambda.Code.fromAsset('layers/psycopg2')` in
`lib/migration-pipeline-stack.ts`).

Build the layer on an Amazon Linux x86_64 host (or an equivalent container) so the compiled
binary matches the Lambda Python 3.12 runtime:

```bash
pip install psycopg2-binary -t layers/psycopg2/python/
```

This produces `layers/psycopg2/python/psycopg2/...`, which CDK then packages as a Lambda
layer. Until you run it, `cdk synth` and `cdk deploy` fail because the asset directory is
empty. Rebuild if you change the Python runtime version.

As an alternative to building the binary, reference a public psycopg2 Lambda layer ARN for
your Region and wire it into the stack in place of the `fromAsset` layer.

## Deployment guide

See the `docs/` directory for a more detailed deployment guide covering IAM permissions,
prerequisites, monitoring, rollback, and troubleshooting.

## Known limitations

- Reverse CDC (optional, Tier 4) replicates a single database per instance. The
  `13_setup_dms_reverse` step configures one Aurora-to-RDS CDC task against the
  database named in the tenant input (default `appdb`). On an instance that hosts
  multiple databases, run the step once per database or extend it to iterate the
  database list. The baseline `KEEP_RDS` rollback (retain the source instance) is
  unaffected and still protects all databases.
- Reverse CDC requires a DMS replication instance to already exist in the Region.
  When none is present the step is skipped with a warning. Set
  `requireDmsReverse: true` on the tenant input to make its absence a hard failure
  instead.
- The pre-promotion WAL/LSN gate (`17_wal_lsn_gate`) assumes the Aurora cluster
  exposes `pg_last_wal_replay_lsn()` as a read replica in recovery. If a topology
  does not, gate on the `AuroraReplicaLag` CloudWatch metric instead.

## Resource naming

All deployed resources use the `aurora-` name prefix (for example
`aurora-rds-to-aurora-migration`, `aurora-fleet-controller`, `aurora-migrate-*`) and the
migration state is stored under the `/aurora/` Systems Manager Parameter Store and Secrets
Manager namespace. To rebrand for your own account, find and replace the `aurora-` prefix in
`lib/`, `bin/`, and `scripts/`, and the `/aurora/` namespace in the Lambda handlers and the
IAM policies in `lib/migration-pipeline-stack.ts`. Keep the two consistent so the IAM
policies continue to match the parameter and secret paths the handlers use.

## Credits

Built by the AWS account team as a reusable reference implementation for fleet-scale
migration of Amazon RDS for PostgreSQL to Amazon Aurora Serverless.
