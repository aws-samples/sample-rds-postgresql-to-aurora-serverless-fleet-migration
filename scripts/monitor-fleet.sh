#!/usr/bin/env bash
###############################################################################
# Aurora Fleet Controller - Live Monitoring Dashboard
# Refreshes every 5 seconds showing fleet status from DynamoDB
#
# Usage:
#   ./scripts/monitor-fleet.sh [FLEET_EXECUTION_ARN]
#
# Compatible with: macOS (Bash 3.2+) and Amazon Linux (Bash 4+/5+)
###############################################################################

REGION="${AWS_DEFAULT_REGION:-us-west-2}"
TABLE_NAME="aurora-fleet-manifest"
TENANT_SM="aurora-rds-to-aurora-migration"
REFRESH_INTERVAL=5
ACCOUNT_ID=$(aws sts get-caller-identity --query Account --output text --region "$REGION" 2>/dev/null)

RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
CYAN='\033[0;36m'
NC='\033[0m'
BOLD='\033[1m'

FLEET_ARN="${1:-}"

while true; do
    # Clear screen
    printf "\033[2J\033[H"

    echo "============================================================================"
    echo -e "  ${BOLD}${BLUE}Aurora Fleet Controller - Live Dashboard${NC}"
    echo -e "  Region: ${CYAN}${REGION}${NC} | Refresh: ${REFRESH_INTERVAL}s | $(date '+%H:%M:%S')"
    echo "============================================================================"

    # Fleet Controller status
    if [ -n "$FLEET_ARN" ]; then
        FC_STATUS=$(aws stepfunctions describe-execution \
            --execution-arn "$FLEET_ARN" \
            --query 'status' --output text \
            --region $REGION 2>/dev/null)
        case $FC_STATUS in
            RUNNING)   echo -e "  Fleet Controller: ${YELLOW}RUNNING${NC}" ;;
            SUCCEEDED) echo -e "  Fleet Controller: ${GREEN}SUCCEEDED${NC}" ;;
            FAILED)    echo -e "  Fleet Controller: ${RED}FAILED${NC}" ;;
            *)         echo -e "  Fleet Controller: ${FC_STATUS}" ;;
        esac
    else
        echo -e "  Fleet Controller: ${YELLOW}(no ARN provided - pass as argument)${NC}"
    fi

    echo ""
    echo "----------------------------------------------------------------------------"
    echo -e "  ${BOLD}FLEET STATUS${NC}"
    echo "----------------------------------------------------------------------------"

    # Query DynamoDB
    SCAN_RESULT=$(aws dynamodb scan \
        --table-name "$TABLE_NAME" \
        --projection-expression "clusterId,#s,tier,executionArn" \
        --expression-attribute-names '{"#s":"status"}' \
        --output json \
        --region $REGION 2>/dev/null)

    # Count by status
    TOTAL=$(echo "$SCAN_RESULT" | jq '.Count' 2>/dev/null)
    PENDING=$(echo "$SCAN_RESULT" | jq '[.Items[] | select(.status.S == "pending")] | length' 2>/dev/null)
    RUNNING=$(echo "$SCAN_RESULT" | jq '[.Items[] | select(.status.S == "running")] | length' 2>/dev/null)
    SUCCEEDED=$(echo "$SCAN_RESULT" | jq '[.Items[] | select(.status.S == "succeeded")] | length' 2>/dev/null)
    FAILED=$(echo "$SCAN_RESULT" | jq '[.Items[] | select(.status.S == "failed")] | length' 2>/dev/null)
    SKIPPED=$(echo "$SCAN_RESULT" | jq '[.Items[] | select(.status.S == "skipped")] | length' 2>/dev/null)

    echo ""
    printf "  ${GREEN}%-12s${NC} ${YELLOW}%-12s${NC} ${BLUE}%-12s${NC} ${RED}%-12s${NC} %-12s\n" "Succeeded" "Running" "Pending" "Failed" "Skipped"
    printf "  ${GREEN}%-12s${NC} ${YELLOW}%-12s${NC} ${BLUE}%-12s${NC} ${RED}%-12s${NC} %-12s\n" "$SUCCEEDED" "$RUNNING" "$PENDING" "$FAILED" "$SKIPPED"
    echo ""

    # Progress bar
    if [ "$TOTAL" -gt 0 ] 2>/dev/null; then
        COMPLETED=$((SUCCEEDED + FAILED + SKIPPED))
        PCT=$((COMPLETED * 100 / TOTAL))
        BAR_WIDTH=50
        FILLED=$((PCT * BAR_WIDTH / 100))
        EMPTY=$((BAR_WIDTH - FILLED))
        printf "  Progress: ["
        printf "${GREEN}%0.s█${NC}" $(seq 1 $FILLED 2>/dev/null)
        printf "%0.s░" $(seq 1 $EMPTY 2>/dev/null)
        printf "] %d/%d (%d%%)\n" "$COMPLETED" "$TOTAL" "$PCT"
    fi

    echo ""
    echo "----------------------------------------------------------------------------"
    echo -e "  ${BOLD}PER-TENANT STATUS${NC}"
    echo "----------------------------------------------------------------------------"
    echo ""
    printf "  ${BOLD}%-25s %-6s %-12s${NC}\n" "Cluster" "Tier" "Status"
    printf "  %-25s %-6s %-12s\n" "-------------------------" "------" "------------"

    # Sort by tier then status
    echo "$SCAN_RESULT" | jq -r '.Items[] | [.clusterId.S, (.tier.N // "?"), .status.S] | @tsv' 2>/dev/null | sort -k2,2n -k3,3 | while IFS=$'\t' read -r cluster tier status; do
        case $status in
            running)   COLOR="$YELLOW"; ICON="▶" ;;
            succeeded) COLOR="$GREEN"; ICON="✓" ;;
            failed)    COLOR="$RED"; ICON="✗" ;;
            pending)   COLOR="$BLUE"; ICON="○" ;;
            skipped)   COLOR="$NC"; ICON="-" ;;
            *)         COLOR="$NC"; ICON="?" ;;
        esac
        printf "  ${COLOR}%s %-25s T%-5s %s${NC}\n" "$ICON" "$cluster" "$tier" "$status"
    done

    # Running child executions
    echo ""
    echo "----------------------------------------------------------------------------"
    echo -e "  ${BOLD}ACTIVE CHILD EXECUTIONS${NC}"
    echo "----------------------------------------------------------------------------"

    RUNNING_EXECS=$(aws stepfunctions list-executions \
        --state-machine-arn "arn:aws:states:${REGION}:${ACCOUNT_ID}:stateMachine:${TENANT_SM}" \
        --status-filter RUNNING \
        --query 'executions[*].{name:name}' \
        --output json \
        --region $REGION 2>/dev/null)

    RUNNING_COUNT=$(echo "$RUNNING_EXECS" | jq 'length' 2>/dev/null)
    if [ "$RUNNING_COUNT" -gt 0 ] 2>/dev/null; then
        echo ""
        echo "$RUNNING_EXECS" | jq -r '.[].name' 2>/dev/null | while read -r name; do
            printf "  ${YELLOW}▶${NC} %s\n" "$name"
        done
    else
        echo ""
        echo "  (none)"
    fi

    echo ""
    echo "============================================================================"
    echo -e "  Press ${BOLD}Ctrl+C${NC} to exit"
    echo "============================================================================"

    sleep $REFRESH_INTERVAL
done
