#!/usr/bin/env bash
###############################################################################
# Aurora Migration Pipeline - Execute and Monitor Single Tenant
#
# Author: AWS Database Migration Specialist SA team
# Date:   May 2026
#
# Compatible with: macOS (Bash 3.2+) and Amazon Linux (Bash 4+/5+)
#
# Starts a single per-tenant state machine execution and polls until completion.
# Useful for testing the pipeline against one instance before running the fleet.
#
# Usage:
#   ./scripts/run-simulation.sh [--monitor-only EXECUTION_ARN]
#
#------------------------------------------------------------------------------
# REVISION HISTORY
#------------------------------------------------------------------------------
# v1.1  2026-07-28
#       Large-database (1 TB+) replication polling support.
#
#       Context: the replication-sync step previously used a fixed poll budget
#       of 30 polls x 60s (~30 minutes). An Aurora read replica built from a
#       1 TB RDS source spends far longer in `preparing-data-migration` /
#       `creating` than that, so the migration was hard-failed mid-build. This
#       was observed on a 1 TB validation run, where the old loop would have
#       failed roughly 6 minutes before the replica finished.
#
#       - Sync progress is now reported live while the pipeline is in the poll
#         loop: poll count, elapsed minutes, next poll interval, and the
#         configured ceiling. A multi-hour 1 TB replica build no longer looks
#         like a hung pipeline.
#       - Completion summary now derives replication duration from the
#         Lambda-tracked `elapsedSeconds` instead of assuming 1 poll = 1 minute.
#         That assumption is no longer true now that intervals escalate.
#       - Added LAG_CEILING_MIN (display only, default 240) to match the
#         MAX_TOTAL_WAIT_SECONDS ceiling on the check-lag Lambda.
#
#       Supporting pipeline changes (lambda/04_check_lag/handler.py,
#       lib/migration-pipeline-stack.ts, bin/app.ts):
#       - Replaced the fixed 30-poll cap with a total time budget, default
#         4 hours, sized for a ~1 TB source.
#       - Poll intervals now escalate 60s (0-30 min) -> 120s (30-90 min) ->
#         300s (90 min+), so small tenants stay fast while long builds poll
#         sparsely instead of burning thousands of Lambda invocations.
#       - The WaitForSync state reads the interval from the Lambda per-poll
#         (WaitTime.secondsPath) rather than using a hardcoded 60s.
#       - The ceiling is now deploy-time tunable for sources materially larger
#         than 1 TB, with no code change:
#             ./scripts/deploy-pipeline.sh --region <r> --email <e> \
#                 --max-lag-wait-seconds 28800     # 8 hours
#
#       Known limitation: this step confirms the replica has finished
#       PROVISIONING (cluster and instance `available`, replication source still
#       attached). It does not measure WAL apply lag. On large, write-heavy
#       sources, check the AuroraReplicaLag CloudWatch metric has settled
#       before approving the cutover gate.
#
# v1.0  2026-05
#       Initial release. Single-tenant execution with step-by-step progress
#       dashboard, health-check loop tracking, and completion summary.
###############################################################################

set -euo pipefail

REGION="${AWS_DEFAULT_REGION:-us-west-2}"
SIM_CLUSTER_ID="sim-tenant-dev"
SIM_INSTANCE_ID="sim-tenant-dev"

RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
NC='\033[0m'

log_info() { echo -e "${BLUE}[INFO]${NC} $1"; }
log_success() { echo -e "${GREEN}[OK]${NC} $1"; }
log_warn() { echo -e "${YELLOW}[WARN]${NC} $1"; }
log_error() { echo -e "${RED}[ERROR]${NC} $1"; }

###############################################################################
# Parse arguments
###############################################################################
MONITOR_ONLY=false
EXECUTION_ARN=""

if [ "${1:-}" = "--monitor-only" ] && [ -n "${2:-}" ]; then
    MONITOR_ONLY=true
    EXECUTION_ARN="$2"
fi

###############################################################################
# Start execution (unless --monitor-only)
###############################################################################
if [ "$MONITOR_ONLY" = false ]; then
    log_info "Resolving state machine ARN..."

    SF_ARN=$(aws stepfunctions list-state-machines \
        --query "stateMachines[?name=='aurora-rds-to-aurora-migration'].stateMachineArn | [0]" \
        --output text \
        --region $REGION)

    if [ "$SF_ARN" = "None" ] || [ -z "$SF_ARN" ]; then
        log_error "Per-tenant state machine 'aurora-rds-to-aurora-migration' not found. Run deploy-simulation.sh first."
        exit 1
    fi
    log_success "State Machine: $SF_ARN"

    # Get source instance ARN
    SOURCE_ARN=$(aws rds describe-db-instances \
        --db-instance-identifier "$SIM_INSTANCE_ID" \
        --query 'DBInstances[0].DBInstanceArn' \
        --output text \
        --region $REGION)

    # Get security group
    SG_ID=$(aws ec2 describe-security-groups \
        --filters "Name=group-name,Values=aurora-db" \
        --query 'SecurityGroups[0].GroupId' \
        --output text \
        --region $REGION)

    EXEC_NAME="sim-${SIM_CLUSTER_ID}-$(date +%Y%m%d%H%M%S)"

    log_info "Starting execution: $EXEC_NAME"

    INPUT=$(cat <<EOF
{
  "clusterId": "${SIM_CLUSTER_ID}",
  "region": "${REGION}",
  "sourceInstanceId": "${SIM_INSTANCE_ID}",
  "sourceInstanceArn": "${SOURCE_ARN}",
  "targetEngineVersion": "15.13",
  "minACU": 0.5,
  "maxACU": 4,
  "subnetGroupName": "aurora-subnet-group",
  "securityGroupIds": ["${SG_ID}"],
  "healthCheckUrl": "",
  "ssmParameterName": "/aurora/${SIM_CLUSTER_ID}/db-endpoint",
  "autoApprove": true,
  "tier": 1,
  "rollbackPlan": "KEEP_RDS",
  "multiAZ": false,
  "maintenanceWindow": "02:00-06:00"
}
EOF
)

    RESULT=$(aws stepfunctions start-execution \
        --state-machine-arn "$SF_ARN" \
        --name "$EXEC_NAME" \
        --input "$INPUT" \
        --region $REGION)

    EXECUTION_ARN=$(echo "$RESULT" | jq -r '.executionArn')
    log_success "Execution started: $EXECUTION_ARN"
fi

###############################################################################
# Monitor execution
###############################################################################
log_info "Monitoring execution..."
echo ""

POLL_INTERVAL=15
ELAPSED=0

# Replication-sync poll ceiling, for display only - must match
# MAX_TOTAL_WAIT_SECONDS on the aurora-migrate-check-lag Lambda
# (default 4h / 240 min; raise via --context maxLagWaitSeconds at deploy time).
LAG_CEILING_MIN="${LAG_CEILING_MIN:-240}"

# Pipeline steps in execution order
PIPELINE_STEPS=(
    "Validate"
    "MigrateParameterGroup"
    "CreateAuroraReplica"
    "AddServerlessInstance"
    "CheckReplicationLag"
    "PreCutoverValidation"
    "DrainConnections"
    "FinalLagCheck"
    "PromoteCluster"
    "ResetSequences"
    "UpdateEndpoint"
    "CreateReaderInstance"
    "SetupDMSReverse"
    "WarmupCluster"
    "PostCutoverHealthCheck"
    "NotifySuccess"
)

STEP_LABELS=(
    "Validate prerequisites"
    "Migrate parameter group"
    "Create Aurora replica"
    "Add db.serverless instance"
    "Check replication lag"
    "Pre-cutover validation"
    "Drain connections"
    "Final lag check"
    "Promote Aurora cluster"
    "Reset sequences"
    "Update SSM endpoint"
    "Create Multi-AZ reader"
    "Setup DMS reverse CDC"
    "Warmup cluster ACUs"
    "Health check loop"
    "Complete"
)

# Track which steps have been seen (Bash 3.2 compatible - uses string matching)
STEPS_SEEN=""

step_is_seen() {
    echo "$STEPS_SEEN" | grep -q "|$1|"
}

mark_step_seen() {
    if ! step_is_seen "$1"; then
        STEPS_SEEN="${STEPS_SEEN}|$1|"
    fi
}

print_pipeline_status() {
    local current_step="$1"
    local elapsed="$2"

    # Clear screen and move to top
    printf "\033[2J\033[H"

    echo "============================================================================"
    echo -e "  ${BLUE}Aurora Migration Pipeline - ${SIM_CLUSTER_ID}${NC}"
    echo -e "  Elapsed: ${elapsed}s | Status: ${YELLOW}RUNNING${NC}"
    echo "============================================================================"
    echo ""

    local i=0
    while [ $i -lt ${#PIPELINE_STEPS[@]} ]; do
        local step="${PIPELINE_STEPS[$i]}"
        local label="${STEP_LABELS[$i]}"

        if [ "$step" = "$current_step" ]; then
            printf "  ${YELLOW}▶ [RUNNING]${NC}  %s\n" "$label"
        elif step_is_seen "$step"; then
            printf "  ${GREEN}✓ [DONE]${NC}     %s\n" "$label"
        else
            printf "  ${BLUE}○ [PENDING]${NC}  %s\n" "$label"
        fi
        i=$((i + 1))
    done

    echo ""
    echo "----------------------------------------------------------------------------"

    # Show extra context for the replication-sync poll loop. On a large source
    # (1 TB+) the Aurora replica build can run for hours and the pipeline will
    # look idle - surface the poll count, elapsed time, and next interval so a
    # long build is visibly progressing rather than appearing hung.
    if [ "$current_step" = "CheckReplicationLag" ]; then
        if [ -n "${LAG_POLL_COUNT:-}" ] && [ "$LAG_POLL_COUNT" != "null" ]; then
            printf "  Replica sync: poll %s, ~%s min elapsed, next check in %ss (ceiling %s min)\n" \
                "$LAG_POLL_COUNT" "${LAG_ELAPSED_MIN:-0}" "${LAG_NEXT_WAIT:-60}" "${LAG_CEILING_MIN:-240}"
            echo "  Intervals escalate 60s → 120s → 300s. Long builds are expected at 1 TB+."
            echo "----------------------------------------------------------------------------"
        fi
    fi

    # Show extra context for health check loop
    if [ "$current_step" = "PostCutoverHealthCheck" ] || [ "$current_step" = "WaitBetweenHealthChecks" ] || [ "$current_step" = "IncrementHealthCounter" ] || [ "$current_step" = "EvaluateHealthResult" ]; then
        local health_elapsed=$(( elapsed - ${HEALTH_START_TIME:-$elapsed} ))
        local checks_done=$(( health_elapsed / 60 ))
        printf "  Health check loop: ~%d/120 checks (%d min of 120 min)\n" "$checks_done" "$(( health_elapsed / 60 ))"
        echo "----------------------------------------------------------------------------"
    fi
}

while true; do
    STATUS=$(aws stepfunctions describe-execution \
        --execution-arn "$EXECUTION_ARN" \
        --query 'status' \
        --output text \
        --region $REGION)

    case $STATUS in
        RUNNING)
            # Get recent events to find current step name
            RECENT_EVENTS=$(aws stepfunctions get-execution-history \
                --execution-arn "$EXECUTION_ARN" \
                --reverse-order \
                --max-results 20 \
                --query 'events[].{type: type, name: stateEnteredEventDetails.name}' \
                --output json \
                --region $REGION 2>/dev/null || echo '[]')

            # Find the most recent state entry
            CURRENT_STEP=$(echo "$RECENT_EVENTS" | jq -r '[.[] | select(.name != null)][0].name // "initializing"')

            # Mark all seen steps from history
            ALL_ENTERED=$(echo "$RECENT_EVENTS" | jq -r '.[] | select(.name != null) | .name' 2>/dev/null)
            for entered_step in $ALL_ENTERED; do
                if [ "$entered_step" != "$CURRENT_STEP" ]; then
                    mark_step_seen "$entered_step"
                fi
            done

            # Also get full history for completed steps (first time or periodically)
            if [ $((ELAPSED % 60)) -eq 0 ]; then
                FULL_HISTORY=$(aws stepfunctions get-execution-history \
                    --execution-arn "$EXECUTION_ARN" \
                    --max-results 100 \
                    --query 'events[?stateEnteredEventDetails != null].stateEnteredEventDetails.name' \
                    --output json \
                    --region $REGION 2>/dev/null || echo '[]')

                for hist_step in $(echo "$FULL_HISTORY" | jq -r '.[]' 2>/dev/null); do
                    if [ "$hist_step" != "$CURRENT_STEP" ]; then
                        mark_step_seen "$hist_step"
                    fi
                done
            fi

            # Track when health loop started
            if [ "$CURRENT_STEP" = "PostCutoverHealthCheck" ] || [ "$CURRENT_STEP" = "WaitBetweenHealthChecks" ]; then
                if [ -z "${HEALTH_START_TIME:-}" ]; then
                    HEALTH_START_TIME=$ELAPSED
                fi
            fi

            # While in the sync loop, pull the latest CheckReplicationLag output so
            # the dashboard can show real progress on a long 1 TB+ replica build.
            if [ "$CURRENT_STEP" = "WaitForSync" ] || [ "$CURRENT_STEP" = "IsSynced" ] || [ "$CURRENT_STEP" = "CheckReplicationLag" ]; then
                LAG_EVENT=$(aws stepfunctions get-execution-history \
                    --execution-arn "$EXECUTION_ARN" \
                    --reverse-order \
                    --max-results 40 \
                    --query 'events[?taskSucceededEventDetails != null].taskSucceededEventDetails.output' \
                    --output json \
                    --region $REGION 2>/dev/null || echo '[]')

                LAG_JSON=$(echo "$LAG_EVENT" | jq -r '[.[] | fromjson? | select(.lagPollCount != null)][0] // empty' 2>/dev/null)
                if [ -n "$LAG_JSON" ]; then
                    LAG_POLL_COUNT=$(echo "$LAG_JSON" | jq -r '.lagPollCount // empty' 2>/dev/null)
                    LAG_NEXT_WAIT=$(echo "$LAG_JSON" | jq -r '.nextWaitSeconds // empty' 2>/dev/null)
                    LAG_ELAPSED_RAW=$(echo "$LAG_JSON" | jq -r '.elapsedSeconds // 0' 2>/dev/null)
                    LAG_ELAPSED_MIN=$((LAG_ELAPSED_RAW / 60))
                fi
            fi

            # Handle Wait/Choice states that map to parent steps
            case $CURRENT_STEP in
                WaitForSync)             mark_step_seen "CheckReplicationLag"; CURRENT_STEP="CheckReplicationLag" ;;
                IsSynced)                CURRENT_STEP="CheckReplicationLag" ;;
                IsAutoApprove)           mark_step_seen "CreateReaderInstance"; CURRENT_STEP="DrainConnections" ;;
                WaitForApproval)         mark_step_seen "CreateReaderInstance"; CURRENT_STEP="DrainConnections" ;;
                InitHealthCounter)       mark_step_seen "WarmupCluster"; CURRENT_STEP="PostCutoverHealthCheck" ;;
                WaitBetweenHealthChecks) CURRENT_STEP="PostCutoverHealthCheck" ;;
                IncrementHealthCounter)  CURRENT_STEP="PostCutoverHealthCheck" ;;
                EvaluateHealthResult)    CURRENT_STEP="PostCutoverHealthCheck" ;;
                HealthLoopComplete)      mark_step_seen "PostCutoverHealthCheck"; CURRENT_STEP="NotifySuccess" ;;
            esac

            print_pipeline_status "$CURRENT_STEP" "$ELAPSED"
            ;;
        SUCCEEDED)
            echo ""
            log_success "Execution SUCCEEDED after ${ELAPSED}s"

            # Get output
            OUTPUT=$(aws stepfunctions describe-execution \
                --execution-arn "$EXECUTION_ARN" \
                --query 'output' \
                --output text \
                --region $REGION)

            # Print formatted summary
            echo ""
            echo "============================================================================"
            echo -e "  ${GREEN}MIGRATION COMPLETE${NC}"
            echo "============================================================================"

            CLUSTER_ID=$(echo "$OUTPUT" | jq -r '.clusterId // "unknown"' 2>/dev/null)
            PROMOTE_TIME=$(echo "$OUTPUT" | jq -r '.promoteResult.promoteDurationSeconds // "N/A"' 2>/dev/null)
            AURORA_EP=$(echo "$OUTPUT" | jq -r '.endpointResult.auroraEndpoint // "N/A"' 2>/dev/null)
            PREV_EP=$(echo "$OUTPUT" | jq -r '.endpointResult.previousEndpoint // "N/A"' 2>/dev/null)
            READER_STATUS=$(echo "$OUTPUT" | jq -r '.createReaderResult.status // "N/A"' 2>/dev/null)
            READER_AZ=$(echo "$OUTPUT" | jq -r '.createReaderResult.availabilityZone // "N/A"' 2>/dev/null)
            DMS_STATUS=$(echo "$OUTPUT" | jq -r '.dmsResult.status // "N/A"' 2>/dev/null)
            WARMUP_ACU=$(echo "$OUTPUT" | jq -r '.warmupResult.currentACU // "N/A"' 2>/dev/null)
            HEALTH_CHECKS=$(echo "$OUTPUT" | jq -r '.healthLoop.checksRun // "N/A"' 2>/dev/null)
            HEALTH_PASS=$(echo "$OUTPUT" | jq -r '.healthResult.passed // "N/A"' 2>/dev/null)
            MULTI_AZ=$(echo "$OUTPUT" | jq -r '.multiAZ // false' 2>/dev/null)
            TIER=$(echo "$OUTPUT" | jq -r '.tier // "N/A"' 2>/dev/null)
            LAG_POLLS=$(echo "$OUTPUT" | jq -r '.lagResult.lagPollCount // "N/A"' 2>/dev/null)
            # Poll intervals escalate (60s → 120s → 300s), so poll count is no
            # longer 1-per-minute. Report the elapsed seconds the Lambda tracked.
            LAG_ELAPSED=$(echo "$OUTPUT" | jq -r '.lagResult.elapsedSeconds // "N/A"' 2>/dev/null)

            MIGRATE_REGION=$(echo "$OUTPUT" | jq -r '.region // "unknown"' 2>/dev/null)

            echo ""
            echo "  Cluster:         $CLUSTER_ID"
            echo "  Region:          $MIGRATE_REGION"
            echo "  Tier:            $TIER"
            echo "  Duration:        ${ELAPSED}s (~$((ELAPSED / 60)) min)"
            echo "  Promote:         ${PROMOTE_TIME}s"
            echo ""
            echo "  Endpoint:        $AURORA_EP"
            echo "  Previous (RDS):  $PREV_EP"
            echo ""

            if [ "$MULTI_AZ" = "true" ]; then
                if [ "$READER_STATUS" = "created" ]; then
                    echo "  Multi-AZ:        Writer + Reader ($READER_AZ)"
                else
                    echo "  Multi-AZ:        $READER_STATUS"
                fi
            else
                echo "  Multi-AZ:        No (single-AZ)"
            fi

            echo "  DMS Reverse:     $DMS_STATUS"
            echo "  Warmup ACU:      $WARMUP_ACU"
            echo "  Health Check:    ${HEALTH_CHECKS}/3 passed (result: $HEALTH_PASS)"
            if [ "$LAG_ELAPSED" != "N/A" ] && [ -n "$LAG_ELAPSED" ]; then
                echo "  Replication:     Synced after $LAG_POLLS polls (~$((LAG_ELAPSED / 60)) min)"
            else
                echo "  Replication:     Synced after $LAG_POLLS polls"
            fi
            echo ""
            echo "  Rollback:        RDS instance retained (${SIM_CLUSTER_ID})"
            echo "============================================================================"
            echo ""

            # Also show full JSON output
            echo "Full output:"
            echo "$OUTPUT" | jq . 2>/dev/null || echo "$OUTPUT"
            break
            ;;
        FAILED)
            echo ""
            log_error "Execution FAILED after ${ELAPSED}s"

            # Show error
            ERROR=$(aws stepfunctions describe-execution \
                --execution-arn "$EXECUTION_ARN" \
                --query '{error: error, cause: cause}' \
                --output json \
                --region $REGION)
            echo ""
            echo "Error details:"
            echo "$ERROR" | jq .
            echo ""

            # Show last few events for debugging
            log_info "Last 5 events:"
            aws stepfunctions get-execution-history \
                --execution-arn "$EXECUTION_ARN" \
                --reverse-order \
                --max-results 5 \
                --query 'events[].{type: type, timestamp: timestamp}' \
                --output table \
                --region $REGION
            break
            ;;
        TIMED_OUT)
            echo ""
            log_error "Execution TIMED OUT after ${ELAPSED}s"
            break
            ;;
        ABORTED)
            echo ""
            log_warn "Execution was ABORTED"
            break
            ;;
    esac

    sleep $POLL_INTERVAL
    ELAPSED=$((ELAPSED + POLL_INTERVAL))
done

echo ""
echo "============================================================================"
echo "  Execution ARN: $EXECUTION_ARN"
echo ""
echo "  View in console:"
echo "  https://${REGION}.console.aws.amazon.com/states/home?region=${REGION}#/executions/details/${EXECUTION_ARN}"
echo ""
echo "  View full history:"
echo "  aws stepfunctions get-execution-history --execution-arn \"$EXECUTION_ARN\" --region $REGION"
echo "============================================================================"
