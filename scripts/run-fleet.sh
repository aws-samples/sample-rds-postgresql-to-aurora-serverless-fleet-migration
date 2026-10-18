#!/usr/bin/env bash
###############################################################################
# Aurora Fleet Controller - Start and Monitor
#
# Author: AWS Database Migration Specialist SA team
# Date:   May 2026
#
# Starts the Fleet Controller execution and automatically launches the
# live monitoring dashboard. Discovers all RDS PostgreSQL in the target
# region, orchestrates migration across tiers, and shows real-time progress.
#
# Usage:
#   ./scripts/run-fleet.sh [OPTIONS]
#
# Options:
#   --region REGION          Target region (default: us-west-2)
#   --dry-run               Validate orchestration without migrating
#   --skip-discovery        Use existing DynamoDB manifest (skip auto-scan)
#   --threshold FLOAT       Failure threshold (default: 0.10)
#   --monitor-only ARN      Attach to an existing Fleet Controller execution
#
# Examples:
#   ./scripts/run-fleet.sh
#   ./scripts/run-fleet.sh --region us-east-2
#   ./scripts/run-fleet.sh --dry-run
#   ./scripts/run-fleet.sh --monitor-only "arn:aws:states:..."
#
# Compatible with: macOS (Bash 3.2+) and Amazon Linux (Bash 4+/5+)
###############################################################################

set -euo pipefail

# Defaults
REGION="us-west-2"
DRY_RUN=false
SKIP_DISCOVERY=false
FORCE_AUTO_APPROVE=false
FAILURE_THRESHOLD="0.10"
MONITOR_ONLY=false
FLEET_ARN=""
REFRESH_INTERVAL=5
TABLE_NAME="aurora-fleet-manifest"
FLEET_SM="aurora-fleet-controller"
TENANT_SM="aurora-rds-to-aurora-migration"

# Colors
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
CYAN='\033[0;36m'
NC='\033[0m'
BOLD='\033[1m'

log_info() { echo -e "${BLUE}[INFO]${NC} $1"; }
log_success() { echo -e "${GREEN}[OK]${NC} $1"; }
log_error() { echo -e "${RED}[ERROR]${NC} $1"; }

###############################################################################
# Parse arguments
###############################################################################
while [ $# -gt 0 ]; do
    case "$1" in
        --region)       REGION="$2"; shift 2 ;;
        --dry-run)      DRY_RUN=true; shift ;;
        --skip-discovery) SKIP_DISCOVERY=true; shift ;;
        --auto-approve) FORCE_AUTO_APPROVE=true; shift ;;
        --threshold)    FAILURE_THRESHOLD="$2"; shift 2 ;;
        --monitor-only) MONITOR_ONLY=true; FLEET_ARN="$2"; shift 2 ;;
        --help|-h)
            echo "Usage: $0 [--region REGION] [--dry-run] [--skip-discovery] [--auto-approve] [--threshold 0.10] [--monitor-only ARN]"
            exit 0 ;;
        *) echo "Unknown option: $1"; exit 1 ;;
    esac
done

###############################################################################
# Start execution (unless --monitor-only)
###############################################################################
if [ "$MONITOR_ONLY" = false ]; then
    # Get account ID
    ACCOUNT_ID=$(aws sts get-caller-identity --query Account --output text --region $REGION)
    FLEET_SM_ARN="arn:aws:states:${REGION}:${ACCOUNT_ID}:stateMachine:${FLEET_SM}"

    log_info "Starting Fleet Controller..."
    log_info "  Region:         $REGION"
    log_info "  Dry Run:        $DRY_RUN"
    log_info "  Skip Discovery: $SKIP_DISCOVERY"
    log_info "  Auto-Approve:   $FORCE_AUTO_APPROVE"
    log_info "  Threshold:      $FAILURE_THRESHOLD"
    echo ""

    EXEC_NAME="fleet-${REGION}-$(date +%Y%m%d%H%M%S)"

    INPUT=$(cat <<EOF
{
  "targetRegion": "${REGION}",
  "dryRun": ${DRY_RUN},
  "skipDiscovery": ${SKIP_DISCOVERY},
  "forceAutoApprove": ${FORCE_AUTO_APPROVE},
  "failureThreshold": ${FAILURE_THRESHOLD},
  "tierConcurrency": {"1": 2, "2": 10, "3": 10, "4": 5}
}
EOF
)

    RESULT=$(aws stepfunctions start-execution \
        --state-machine-arn "$FLEET_SM_ARN" \
        --name "$EXEC_NAME" \
        --input "$INPUT" \
        --region $REGION)

    FLEET_ARN=$(echo "$RESULT" | jq -r '.executionArn')
    log_success "Fleet Controller started: $EXEC_NAME"
    log_success "ARN: $FLEET_ARN"
    echo ""

    # Wait for discovery step to complete and show results
    if [ "$SKIP_DISCOVERY" = false ] && [ "$DRY_RUN" = false ]; then
        log_info "Waiting for fleet discovery to complete (may take up to 2 min on first run)..."
        DISCOVERY_DONE=false
        for i in $(seq 1 60); do
            sleep 3
            HISTORY=$(aws stepfunctions get-execution-history \
                --execution-arn "$FLEET_ARN" \
                --max-results 20 \
                --query 'events[?stateExitedEventDetails.name==`DiscoverRegion`].stateExitedEventDetails.output' \
                --output json \
                --region $REGION 2>/dev/null || echo '[]')

            if echo "$HISTORY" | jq -e '.[0]' > /dev/null 2>&1; then
                DISCOVERY_OUTPUT=$(echo "$HISTORY" | jq -r '.[0]' 2>/dev/null)
                DISCOVERY_DONE=true
                break
            fi
        done

        if [ "$DISCOVERY_DONE" = true ]; then
            # Discovery output may be nested under .discoveryResult (Step Functions state output)
            # or at top level (direct Lambda response) - handle both
            DISC_DATA=$(echo "$DISCOVERY_OUTPUT" | jq 'if .discoveryResult then .discoveryResult else . end' 2>/dev/null)
            DISC_COUNT=$(echo "$DISC_DATA" | jq -r '.discovered // 0' 2>/dev/null)
            DISC_SKIPPED=$(echo "$DISC_DATA" | jq -r '.skipped // 0' 2>/dev/null)
            DISC_UPGRADE=$(echo "$DISC_DATA" | jq -r '.needsUpgrade // 0' 2>/dev/null)
            DISC_NEW=$(echo "$DISC_DATA" | jq -r '.newInManifest // 0' 2>/dev/null)
            DISC_UPDATED=$(echo "$DISC_DATA" | jq -r '.updatedInManifest // 0' 2>/dev/null)
            DISC_T1=$(echo "$DISC_DATA" | jq -r '.tierBreakdown["1"] // 0' 2>/dev/null)
            DISC_T2=$(echo "$DISC_DATA" | jq -r '.tierBreakdown["2"] // 0' 2>/dev/null)
            DISC_T3=$(echo "$DISC_DATA" | jq -r '.tierBreakdown["3"] // 0' 2>/dev/null)
            DISC_T4=$(echo "$DISC_DATA" | jq -r '.tierBreakdown["4"] // 0' 2>/dev/null)
            DISC_VERSIONS=$(echo "$DISC_DATA" | jq -r '.versions // {}' 2>/dev/null)

            echo ""
            echo "============================================================================"
            echo -e "  ${BOLD}${GREEN}FLEET DISCOVERY COMPLETE${NC}"
            echo "============================================================================"
            echo ""
            echo -e "  Instances found:    ${BOLD}${DISC_COUNT}${NC} (migration ready)"
            echo -e "  Skipped:            ${DISC_SKIPPED} (already Aurora or unavailable)"
            echo -e "  Needs PG upgrade:   ${DISC_UPGRADE}"
            echo -e "  New in manifest:    ${DISC_NEW}"
            echo -e "  Updated:            ${DISC_UPDATED}"
            echo ""
            echo "  PostgreSQL Versions:"
            echo "$DISC_VERSIONS" | jq -r 'to_entries[] | "    PG \(.key):  \(.value) instances"' 2>/dev/null
            echo ""
            echo "  Tier Breakdown:"
            echo "    Tier 1 (canary):   $DISC_T1"
            echo "    Tier 2 (low):      $DISC_T2"
            echo "    Tier 3 (medium):   $DISC_T3"
            echo "    Tier 4 (critical): $DISC_T4"
            echo ""

            if [ "$DISC_UPGRADE" -gt 0 ] 2>/dev/null; then
                echo -e "  ${YELLOW}⚠ Instances needing PG upgrade (excluded from migration):${NC}"
                echo "$DISCOVERY_OUTPUT" | jq -r '.upgradeRequired[]' 2>/dev/null | while read -r inst; do
                    echo -e "    ${YELLOW}⚠${NC} $inst"
                done
                echo ""
            fi

            echo "============================================================================"
            echo ""
        else
            log_info "Discovery still running... dashboard will show results."
        fi
    fi

    log_info "Launching live dashboard..."
    echo ""
    sleep 2
fi

###############################################################################
# Get account ID for tenant SM ARN
###############################################################################
ACCOUNT_ID=$(echo "$FLEET_ARN" | cut -d: -f5)
TENANT_SM_ARN="arn:aws:states:${REGION}:${ACCOUNT_ID}:stateMachine:${TENANT_SM}"

###############################################################################
# Live monitoring dashboard
###############################################################################
while true; do
    # Clear screen
    printf "\033[2J\033[H"

    echo "============================================================================"
    echo -e "  ${BOLD}${BLUE}Aurora Fleet Controller - Live Dashboard${NC}"
    echo -e "  Region: ${CYAN}${REGION}${NC} | Refresh: ${REFRESH_INTERVAL}s | $(date '+%H:%M:%S')"
    echo "============================================================================"

    # Fleet Controller status
    FC_STATUS=$(aws stepfunctions describe-execution \
        --execution-arn "$FLEET_ARN" \
        --query 'status' --output text \
        --region $REGION 2>/dev/null || echo "UNKNOWN")

    case $FC_STATUS in
        RUNNING)   echo -e "  Fleet Controller: ${YELLOW}● RUNNING${NC}" ;;
        SUCCEEDED) echo -e "  Fleet Controller: ${GREEN}● SUCCEEDED${NC}" ;;
        FAILED)    echo -e "  Fleet Controller: ${RED}● FAILED${NC}" ;;
        TIMED_OUT) echo -e "  Fleet Controller: ${RED}● TIMED OUT${NC}" ;;
        ABORTED)   echo -e "  Fleet Controller: ${YELLOW}● ABORTED${NC}" ;;
        *)         echo -e "  Fleet Controller: $FC_STATUS" ;;
    esac

    if [ "$DRY_RUN" = true ]; then
        echo -e "  Mode: ${CYAN}DRY RUN (no migrations executed)${NC}"
    fi

    echo ""
    echo "----------------------------------------------------------------------------"
    echo -e "  ${BOLD}FLEET PROGRESS${NC}"
    echo "----------------------------------------------------------------------------"

    # Query DynamoDB
    SCAN_RESULT=$(aws dynamodb scan \
        --table-name "$TABLE_NAME" \
        --projection-expression "clusterId,#s,tier" \
        --expression-attribute-names '{"#s":"status"}' \
        --output json \
        --region $REGION 2>/dev/null || echo '{"Items":[],"Count":0}')

    # Count by status
    TOTAL=$(echo "$SCAN_RESULT" | jq '.Count' 2>/dev/null || echo 0)
    PENDING=$(echo "$SCAN_RESULT" | jq '[.Items[] | select(.status.S == "pending")] | length' 2>/dev/null || echo 0)
    RUNNING_COUNT=$(echo "$SCAN_RESULT" | jq '[.Items[] | select(.status.S == "running")] | length' 2>/dev/null || echo 0)
    SUCCEEDED=$(echo "$SCAN_RESULT" | jq '[.Items[] | select(.status.S == "succeeded")] | length' 2>/dev/null || echo 0)
    FAILED=$(echo "$SCAN_RESULT" | jq '[.Items[] | select(.status.S == "failed")] | length' 2>/dev/null || echo 0)
    SKIPPED=$(echo "$SCAN_RESULT" | jq '[.Items[] | select(.status.S == "skipped")] | length' 2>/dev/null || echo 0)

    echo ""
    printf "  ${GREEN}✓ Succeeded: %-4s${NC}  ${YELLOW}▶ Running: %-4s${NC}  ${BLUE}○ Pending: %-4s${NC}  ${RED}✗ Failed: %-4s${NC}\n" "$SUCCEEDED" "$RUNNING_COUNT" "$PENDING" "$FAILED"
    echo ""

    # Progress bar
    if [ "$TOTAL" -gt 0 ] 2>/dev/null; then
        COMPLETED=$((SUCCEEDED + FAILED + SKIPPED))
        PCT=$((COMPLETED * 100 / TOTAL))
        BAR_WIDTH=50
        FILLED=$((PCT * BAR_WIDTH / 100))
        EMPTY=$((BAR_WIDTH - FILLED))
        printf "  ["
        i=0; while [ $i -lt $FILLED ]; do printf "${GREEN}█${NC}"; i=$((i+1)); done
        i=0; while [ $i -lt $EMPTY ]; do printf "░"; i=$((i+1)); done
        printf "] %d/%d (%d%%)\n" "$COMPLETED" "$TOTAL" "$PCT"
    fi

    echo ""
    echo "----------------------------------------------------------------------------"
    echo -e "  ${BOLD}PER-TENANT STATUS${NC}"
    echo "----------------------------------------------------------------------------"
    echo ""
    printf "  ${BOLD}%-28s %-6s %-12s${NC}\n" "Cluster" "Tier" "Status"
    printf "  %-28s %-6s %-12s\n" "----------------------------" "------" "------------"

    # Display per tenant sorted by tier then name
    echo "$SCAN_RESULT" | jq -r '.Items[] | [.clusterId.S, (.tier.N // "?"), .status.S] | @tsv' 2>/dev/null | sort -k2,2n -k1,1 | while IFS=$'\t' read -r cluster tier status; do
        case $status in
            running)   COLOR="$YELLOW"; ICON="▶" ;;
            succeeded) COLOR="$GREEN"; ICON="✓" ;;
            failed)    COLOR="$RED"; ICON="✗" ;;
            pending)   COLOR="$BLUE"; ICON="○" ;;
            skipped)   COLOR="$NC"; ICON="-" ;;
            *)         COLOR="$NC"; ICON="?" ;;
        esac
        printf "  ${COLOR}%s %-28s T%-5s %s${NC}\n" "$ICON" "$cluster" "$tier" "$status"
    done

    # Active child executions
    echo ""
    echo "----------------------------------------------------------------------------"
    echo -e "  ${BOLD}ACTIVE MIGRATIONS${NC}"
    echo "----------------------------------------------------------------------------"

    RUNNING_EXECS=$(aws stepfunctions list-executions \
        --state-machine-arn "$TENANT_SM_ARN" \
        --status-filter RUNNING \
        --query 'executions[*].name' \
        --output json \
        --region $REGION 2>/dev/null || echo '[]')

    EXEC_COUNT=$(echo "$RUNNING_EXECS" | jq 'length' 2>/dev/null || echo 0)
    echo ""
    if [ "$EXEC_COUNT" -gt 0 ] 2>/dev/null; then
        echo "$RUNNING_EXECS" | jq -r '.[]' 2>/dev/null | while read -r name; do
            printf "  ${YELLOW}▶${NC} %s\n" "$name"
        done
    else
        echo "  (none currently running)"
    fi

    echo ""
    echo "============================================================================"
    echo -e "  Execution: ${CYAN}${FLEET_ARN}${NC}"
    echo -e "  Press ${BOLD}Ctrl+C${NC} to exit dashboard (execution continues in AWS)"
    echo "============================================================================"

    # Exit if fleet controller is done
    if [ "$FC_STATUS" = "SUCCEEDED" ] || [ "$FC_STATUS" = "FAILED" ] || [ "$FC_STATUS" = "TIMED_OUT" ] || [ "$FC_STATUS" = "ABORTED" ]; then
        break
    fi

    sleep $REFRESH_INTERVAL
done

###############################################################################
# Final Report
###############################################################################
echo ""
echo ""

if [ "$FC_STATUS" = "SUCCEEDED" ]; then
    echo -e "${GREEN}${BOLD}"
    echo "╔══════════════════════════════════════════════════════════════════════════════╗"
    echo "║                    FLEET MIGRATION COMPLETE - SUCCESS                       ║"
    echo "╚══════════════════════════════════════════════════════════════════════════════╝"
    echo -e "${NC}"
else
    echo -e "${RED}${BOLD}"
    echo "╔══════════════════════════════════════════════════════════════════════════════╗"
    echo "║                    FLEET MIGRATION STOPPED - ${FC_STATUS}                          ║"
    echo "╚══════════════════════════════════════════════════════════════════════════════╝"
    echo -e "${NC}"
fi

echo ""
echo -e "  ${BOLD}Region:${NC}          $REGION"
echo -e "  ${BOLD}Status:${NC}          $FC_STATUS"
echo -e "  ${BOLD}Total Tenants:${NC}   $TOTAL"
echo -e "  ${BOLD}Succeeded:${NC}       ${GREEN}$SUCCEEDED${NC}"
echo -e "  ${BOLD}Failed:${NC}          ${RED}$FAILED${NC}"
echo -e "  ${BOLD}Skipped:${NC}         $SKIPPED"
echo ""

# Get detailed results from DynamoDB (most reliable source - has all tenants from this run)
echo "============================================================================"
echo -e "  ${BOLD}MIGRATION RESULTS (Per Tenant)${NC}"
echo "============================================================================"
echo ""
printf "  ${BOLD}%-22s %-6s %-10s %-10s %-10s %-22s${NC}\n" "Cluster" "Tier" "Status" "Promote" "ACU" "Aurora Endpoint"
printf "  %-22s %-6s %-10s %-10s %-10s %-22s\n" "----------------------" "------" "----------" "----------" "----------" "----------------------"

# Query DynamoDB for succeeded tenants and get their execution details
SUCCEEDED_ITEMS=$(aws dynamodb scan \
    --table-name "$TABLE_NAME" \
    --filter-expression "#s = :status" \
    --expression-attribute-names '{"#s":"status"}' \
    --expression-attribute-values '{":status":{"S":"succeeded"}}' \
    --projection-expression "clusterId,tier,executionArn" \
    --output json \
    --region $REGION 2>/dev/null || echo '{"Items":[]}')

# Write to temp file to avoid subshell issue with pipe + while on Bash 3.2
# Compatible with both macOS and Amazon Linux
REPORT_TMP=$(mktemp /tmp/aurora-fleet-report.XXXXXX)
TENANTS_TMP=$(mktemp /tmp/aurora-fleet-tenants.XXXXXX)
echo "" > "$REPORT_TMP"

echo "$SUCCEEDED_ITEMS" | jq -r '.Items[] | [.clusterId.S, (.tier.N // "?"), (.executionArn.S // "")] | @tsv' 2>/dev/null | sort -k2,2n -k1,1 > "$TENANTS_TMP"

while IFS=$'\t' read -r cluster tier exec_arn; do
    PROMOTE_TIME="N/A"
    WARMUP_ACU="N/A"
    SHORT_EP="N/A"

    if [ -n "$exec_arn" ] && [ "$exec_arn" != "" ]; then
        OUTPUT=$(aws stepfunctions describe-execution \
            --execution-arn "$exec_arn" \
            --query 'output' --output text \
            --region $REGION 2>/dev/null)

        if [ -n "$OUTPUT" ] && [ "$OUTPUT" != "None" ]; then
            PROMOTE_TIME=$(echo "$OUTPUT" | jq -r '.promoteResult.promoteDurationSeconds // .error.promoteResult.promoteDurationSeconds // "N/A"' 2>/dev/null)
            WARMUP_ACU=$(echo "$OUTPUT" | jq -r '(.warmupResult.currentACU // .error.warmupResult.currentACU // "N/A") | if type == "number" then (. * 10 | round | . / 10) else . end' 2>/dev/null)
            AURORA_EP=$(echo "$OUTPUT" | jq -r '.endpointResult.auroraEndpoint // .error.endpointResult.auroraEndpoint // "N/A"' 2>/dev/null)
            if [ "$AURORA_EP" = "N/A" ] || [ "$AURORA_EP" = "null" ]; then
                # Try to get endpoint from Aurora cluster directly
                AURORA_EP=$(echo "$OUTPUT" | jq -r '.replicaResult.auroraEndpoint // .error.replicaResult.auroraEndpoint // "N/A"' 2>/dev/null)
            fi
            SHORT_EP=$(echo "$AURORA_EP" | cut -d. -f1)
            if [ "$SHORT_EP" = "N/A" ] || [ "$SHORT_EP" = "null" ]; then
                SHORT_EP="${cluster}-aurora"
            fi
        fi
    fi

    printf "  ${GREEN}✓${NC} %-22s T%-5s %-10s %-10s %-10s %s\n" "$cluster" "$tier" "succeeded" "${PROMOTE_TIME}s" "${WARMUP_ACU}" "$SHORT_EP" >> "$REPORT_TMP"
done < "$TENANTS_TMP"

# Display report
cat "$REPORT_TMP"

# Show failed tenants
FAILED_ITEMS=$(aws dynamodb scan \
    --table-name "$TABLE_NAME" \
    --filter-expression "#s = :status" \
    --expression-attribute-names '{"#s":"status"}' \
    --expression-attribute-values '{":status":{"S":"failed"}}' \
    --projection-expression "clusterId,tier" \
    --output json \
    --region $REGION 2>/dev/null || echo '{"Items":[]}')

FAILED_LIST=$(echo "$FAILED_ITEMS" | jq -r '.Items[] | .clusterId.S' 2>/dev/null)
if [ -n "$FAILED_LIST" ]; then
    echo "$FAILED_LIST" | while read -r cluster; do
        printf "  ${RED}✗${NC} %-22s %-6s %-10s\n" "$cluster" "?" "failed"
    done
fi

# Cleanup temp files
rm -f "$REPORT_TMP" "$TENANTS_TMP"

echo ""
echo "============================================================================"
echo -e "  ${BOLD}SUMMARY${NC}"
echo "============================================================================"
echo ""

# Fresh counts from DynamoDB
FINAL_SCAN=$(aws dynamodb scan \
    --table-name "$TABLE_NAME" \
    --projection-expression "clusterId,#s" \
    --expression-attribute-names '{"#s":"status"}' \
    --output json \
    --region $REGION 2>/dev/null || echo '{"Items":[],"Count":0}')

FINAL_TOTAL=$(echo "$FINAL_SCAN" | jq '.Count' 2>/dev/null || echo 0)
FINAL_SUCCEEDED=$(echo "$FINAL_SCAN" | jq '[.Items[] | select(.status.S == "succeeded")] | length' 2>/dev/null || echo 0)
FINAL_FAILED=$(echo "$FINAL_SCAN" | jq '[.Items[] | select(.status.S == "failed")] | length' 2>/dev/null || echo 0)

if [ "$FINAL_TOTAL" -gt 0 ] 2>/dev/null; then
    FINAL_PCT=$((FINAL_SUCCEEDED * 100 / FINAL_TOTAL))
else
    FINAL_PCT=0
fi

echo -e "  Success Rate:      ${GREEN}${FINAL_SUCCEEDED}/${FINAL_TOTAL}${NC} (${FINAL_PCT}%)"
echo -e "  Failed:            ${RED}${FINAL_FAILED}${NC}"

if [ "$FINAL_FAILED" -gt 0 ] 2>/dev/null; then
    echo ""
    echo -e "  ${RED}Failed Tenants:${NC}"
    echo "$FINAL_SCAN" | jq -r '.Items[] | select(.status.S == "failed") | .clusterId.S' 2>/dev/null | while read -r failed_cluster; do
        printf "    ${RED}✗${NC} %s\n" "$failed_cluster"
    done
fi

echo ""
echo "  Execution ARN:     $FLEET_ARN"
echo ""
echo "  View in console:"
echo "  https://${REGION}.console.aws.amazon.com/states/home?region=${REGION}#/executions/details/${FLEET_ARN}"
echo ""
echo "============================================================================"
