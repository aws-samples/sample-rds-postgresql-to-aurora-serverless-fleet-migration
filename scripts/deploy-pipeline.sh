#!/usr/bin/env bash
###############################################################################
# Aurora Migration Pipeline Template - Pipeline Deployment
#
# Author: AWS Database Migration Specialist SA team
# Date:   May 2026
#
# Interactive deployment script that:
#   1. Discovers VPCs and private subnets in the target account/region
#   2. Lets the user select which VPC and subnets to use
#   3. Validates the selection (private only, multi-AZ)
#   4. Deploys CDK stacks with the selected network configuration
#
# All Lambda functions run inside the selected VPC with no public access.
# VPC endpoints are created for AWS service connectivity.
#
# Usage:
#   ./scripts/deploy-pipeline.sh --region <region>
#   ./scripts/deploy-pipeline.sh --region ca-central-1 --email admin@example.com
#
# Compatible with: macOS (Bash 3.2+) and Amazon Linux (Bash 4+/5+)
#
#------------------------------------------------------------------------------
# REVISION HISTORY
#------------------------------------------------------------------------------
# v1.1  2026-07-28
#       Added --max-lag-wait-seconds to support large databases (1 TB+).
#
#       Sets the total time budget for the replication-sync poll loop, passed
#       through to the check-lag Lambda as MAX_TOTAL_WAIT_SECONDS. Defaults to
#       14400 (4 hours), which covers a ~1 TB source; the flag is only passed to
#       CDK when explicitly overridden, so the pipeline default stays defined in
#       one place. Validated as a positive integer below the 24h state machine
#       timeout.
#
#       Sizing guidance:
#         up to ~1 TB   default (4 hours) is sufficient
#         1-2 TB        --max-lag-wait-seconds 28800    (8 hours)
#         2 TB+         measure a replica build first, then set with headroom
#
#       Alternative for very large sources: pre-stage the Aurora replica days
#       ahead of the cutover window and let the pipeline pick it up already
#       caught up, which keeps the sync loop short regardless of source size.
#
# 
###############################################################################

set -euo pipefail

PROJECT_DIR="$(cd "$(dirname "$0")/.." && pwd)"

# Defaults
REGION=""
NOTIFICATION_EMAIL=""
SKIP_CONFIRM=false
# Replication-sync poll ceiling (seconds). Empty = use the pipeline default of
# 4 hours, which covers a ~1 TB source. Raise for materially larger sources.
MAX_LAG_WAIT_SECONDS=""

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
log_warn() { echo -e "${YELLOW}[WARN]${NC} $1"; }
log_error() { echo -e "${RED}[ERROR]${NC} $1"; }

###############################################################################
# Parse arguments
###############################################################################
while [ $# -gt 0 ]; do
    case "$1" in
        --region)    REGION="$2"; shift 2 ;;
        --email)     NOTIFICATION_EMAIL="$2"; shift 2 ;;
        --max-lag-wait-seconds) MAX_LAG_WAIT_SECONDS="$2"; shift 2 ;;
        --yes|-y)    SKIP_CONFIRM=true; shift ;;
        --help|-h)
            echo "Usage: $0 --region <aws-region> [--email <notification-email>] [--yes]"
            echo ""
            echo "Options:"
            echo "  --region REGION    AWS region to deploy into (required)"
            echo "  --email EMAIL      Notification email for SNS alerts (prompted if omitted)"
            echo "  --yes              Skip confirmation prompts"
            echo "  --max-lag-wait-seconds N"
            echo "                     Total time budget for the replication-sync poll loop."
            echo "                     Default 14400 (4 hours), which covers a ~1 TB source."
            echo "                     Raise for materially larger or write-heavy sources,"
            echo "                     e.g. 28800 for 8 hours."
            echo ""
            echo "This script will:"
            echo "  1. List all VPCs in the region"
            echo "  2. Let you select a VPC and private subnets"
            echo "  3. Validate network configuration (private only, multi-AZ)"
            echo "  4. Deploy CDK stacks into the selected VPC"
            exit 0
            ;;
        *) log_error "Unknown option: $1"; exit 1 ;;
    esac
done

if [ -z "$REGION" ]; then
    log_error "--region is required"
    echo "Usage: $0 --region <aws-region>"
    exit 1
fi

if [ -n "$MAX_LAG_WAIT_SECONDS" ]; then
    case "$MAX_LAG_WAIT_SECONDS" in
        ''|*[!0-9]*)
            log_error "--max-lag-wait-seconds must be a positive integer (seconds), got: $MAX_LAG_WAIT_SECONDS"
            exit 1
            ;;
    esac
    # The per-tenant state machine has a 24h ceiling of its own; a sync budget
    # at or above that can never be reached.
    if [ "$MAX_LAG_WAIT_SECONDS" -ge 86400 ]; then
        log_error "--max-lag-wait-seconds must be under 86400 (the 24h state machine timeout)"
        exit 1
    fi
fi

###############################################################################
# Step 0: Verify prerequisites
###############################################################################
echo ""
echo "============================================================================"
echo -e "  ${BOLD}Aurora Migration Pipeline Template - Pipeline Deployment${NC}"
echo -e "  Region: ${CYAN}${REGION}${NC}"
echo "============================================================================"
echo ""

log_info "Verifying prerequisites..."

command -v aws >/dev/null 2>&1 || { log_error "AWS CLI not found"; exit 1; }
command -v jq >/dev/null 2>&1 || { log_error "jq not found"; exit 1; }
command -v cdk >/dev/null 2>&1 || { log_error "CDK CLI not found. Run: npm install -g aws-cdk"; exit 1; }
command -v node >/dev/null 2>&1 || { log_error "Node.js not found"; exit 1; }

ACCOUNT_ID=$(aws sts get-caller-identity --query Account --output text --region "$REGION")
CALLER_ARN=$(aws sts get-caller-identity --query Arn --output text --region "$REGION")

log_success "Account: $ACCOUNT_ID"
log_success "Identity: $CALLER_ARN"
log_success "Region: $REGION"
echo ""

###############################################################################
# Step 1: Prompt for notification email
###############################################################################
if [ -z "$NOTIFICATION_EMAIL" ]; then
    echo -n "  Enter notification email for migration alerts: "
    read -r NOTIFICATION_EMAIL
    if [ -z "$NOTIFICATION_EMAIL" ]; then
        log_error "Notification email is required"
        exit 1
    fi
fi
log_success "Notifications: $NOTIFICATION_EMAIL"
echo ""

###############################################################################
# Step 2: Discover and list VPCs
###############################################################################
echo "============================================================================"
echo -e "  ${BOLD}STEP 1: Select VPC${NC}"
echo "============================================================================"
echo ""

VPC_DATA=$(aws ec2 describe-vpcs \
    --query 'Vpcs[].{VpcId:VpcId,CidrBlock:CidrBlock,IsDefault:IsDefault,Name:Tags[?Key==`Name`].Value|[0]}' \
    --output json --region "$REGION")

VPC_COUNT=$(echo "$VPC_DATA" | jq 'length')

if [ "$VPC_COUNT" -eq 0 ]; then
    log_error "No VPCs found in $REGION"
    exit 1
fi

echo -e "  ${BOLD}Available VPCs in ${REGION}:${NC}"
echo ""
printf "  ${BOLD}%-4s %-24s %-18s %-8s %s${NC}\n" "#" "VPC ID" "CIDR" "Default" "Name"
printf "  %-4s %-24s %-18s %-8s %s\n" "----" "------------------------" "------------------" "--------" "----"

INDEX=1
echo "$VPC_DATA" | jq -r '.[] | [.VpcId, .CidrBlock, (.IsDefault | tostring), (.Name // "-")] | @tsv' | while IFS=$'\t' read -r vpc_id cidr is_default name; do
    if [ "$is_default" = "true" ]; then
        printf "  ${CYAN}%-4s %-24s %-18s %-8s %s${NC}\n" "$INDEX)" "$vpc_id" "$cidr" "yes" "$name"
    else
        printf "  %-4s %-24s %-18s %-8s %s\n" "$INDEX)" "$vpc_id" "$cidr" "no" "$name"
    fi
    INDEX=$((INDEX + 1))
done

echo ""
echo -n "  Select VPC number (1-${VPC_COUNT}): "
read -r VPC_SELECTION

if [ -z "$VPC_SELECTION" ] || [ "$VPC_SELECTION" -lt 1 ] || [ "$VPC_SELECTION" -gt "$VPC_COUNT" ] 2>/dev/null; then
    log_error "Invalid selection"
    exit 1
fi

SELECTED_VPC=$(echo "$VPC_DATA" | jq -r ".[$((VPC_SELECTION - 1))].VpcId")
SELECTED_CIDR=$(echo "$VPC_DATA" | jq -r ".[$((VPC_SELECTION - 1))].CidrBlock")
SELECTED_VPC_NAME=$(echo "$VPC_DATA" | jq -r ".[$((VPC_SELECTION - 1))].Name // \"unnamed\"")

log_success "Selected: $SELECTED_VPC ($SELECTED_CIDR) - $SELECTED_VPC_NAME"
echo ""

###############################################################################
# Step 3: Discover and list private subnets
###############################################################################
echo "============================================================================"
echo -e "  ${BOLD}STEP 2: Select Private Subnets${NC}"
echo "============================================================================"
echo ""

SUBNET_DATA=$(aws ec2 describe-subnets \
    --filters "Name=vpc-id,Values=$SELECTED_VPC" \
    --query 'Subnets[].{SubnetId:SubnetId,AvailabilityZone:AvailabilityZone,CidrBlock:CidrBlock,AvailableIps:AvailableIpAddressCount,MapPublicIp:MapPublicIpOnLaunch,Name:Tags[?Key==`Name`].Value|[0]}' \
    --output json --region "$REGION")

SUBNET_COUNT=$(echo "$SUBNET_DATA" | jq 'length')

if [ "$SUBNET_COUNT" -eq 0 ]; then
    log_error "No subnets found in VPC $SELECTED_VPC"
    exit 1
fi

# Separate private and public subnets
PRIVATE_SUBNETS=$(echo "$SUBNET_DATA" | jq '[.[] | select(.MapPublicIp == false)]')
PUBLIC_SUBNETS=$(echo "$SUBNET_DATA" | jq '[.[] | select(.MapPublicIp == true)]')
PRIVATE_COUNT=$(echo "$PRIVATE_SUBNETS" | jq 'length')
PUBLIC_COUNT=$(echo "$PUBLIC_SUBNETS" | jq 'length')

echo -e "  ${BOLD}Private Subnets (no public IP):${NC}"
echo ""
printf "  ${BOLD}%-4s %-26s %-14s %-18s %-8s %s${NC}\n" "#" "Subnet ID" "AZ" "CIDR" "Free IPs" "Name"
printf "  %-4s %-26s %-14s %-18s %-8s %s\n" "----" "--------------------------" "--------------" "------------------" "--------" "----"

INDEX=1
echo "$PRIVATE_SUBNETS" | jq -r '.[] | [.SubnetId, .AvailabilityZone, .CidrBlock, (.AvailableIps | tostring), (.Name // "-")] | @tsv' | while IFS=$'\t' read -r subnet_id az cidr free_ips name; do
    if [ "$free_ips" -lt 10 ] 2>/dev/null; then
        printf "  ${RED}%-4s %-26s %-14s %-18s %-8s %s${NC}\n" "$INDEX)" "$subnet_id" "$az" "$cidr" "$free_ips" "$name"
    else
        printf "  ${GREEN}%-4s %-26s %-14s %-18s %-8s %s${NC}\n" "$INDEX)" "$subnet_id" "$az" "$cidr" "$free_ips" "$name"
    fi
    INDEX=$((INDEX + 1))
done

if [ "$PUBLIC_COUNT" -gt 0 ]; then
    echo ""
    echo -e "  ${YELLOW}Public Subnets (excluded - not usable for private deployment):${NC}"
    echo "$PUBLIC_SUBNETS" | jq -r '.[] | "    x \(.SubnetId)  \(.AvailabilityZone)  \(.CidrBlock)  \(.Name // "-")"'
fi

echo ""
if [ "$PRIVATE_COUNT" -eq 0 ]; then
    log_error "No private subnets found in VPC $SELECTED_VPC. All Lambda functions must run in private subnets."
    log_error "Create private subnets (no auto-assign public IP, no route to internet gateway) and re-run."
    exit 1
fi

if [ "$PRIVATE_COUNT" -lt 2 ]; then
    log_warn "Only $PRIVATE_COUNT private subnet found. Recommend at least 2 in different AZs for high availability."
fi

echo -n "  Select subnet numbers (comma-separated, e.g. 1,2,3) or 'all' for all private subnets: "
read -r SUBNET_SELECTION

if [ "$SUBNET_SELECTION" = "all" ]; then
    SELECTED_SUBNET_IDS=$(echo "$PRIVATE_SUBNETS" | jq -r '.[].SubnetId' | tr '\n' ',' | sed 's/,$//')
else
    SELECTED_SUBNET_IDS=""
    IFS=',' read -ra SELECTIONS <<< "$SUBNET_SELECTION"
    for sel in "${SELECTIONS[@]}"; do
        sel=$(echo "$sel" | tr -d ' ')
        if [ "$sel" -ge 1 ] && [ "$sel" -le "$PRIVATE_COUNT" ] 2>/dev/null; then
            SUBNET_ID=$(echo "$PRIVATE_SUBNETS" | jq -r ".[$((sel - 1))].SubnetId")
            if [ -n "$SELECTED_SUBNET_IDS" ]; then
                SELECTED_SUBNET_IDS="${SELECTED_SUBNET_IDS},${SUBNET_ID}"
            else
                SELECTED_SUBNET_IDS="$SUBNET_ID"
            fi
        else
            log_error "Invalid subnet number: $sel"
            exit 1
        fi
    done
fi

if [ -z "$SELECTED_SUBNET_IDS" ]; then
    log_error "No subnets selected"
    exit 1
fi

# Count selected AZs
SELECTED_AZ_COUNT=$(echo "$SELECTED_SUBNET_IDS" | tr ',' '\n' | while read -r sid; do
    echo "$PRIVATE_SUBNETS" | jq -r --arg id "$sid" '.[] | select(.SubnetId == $id) | .AvailabilityZone'
done | sort -u | wc -l | tr -d ' ')

log_success "Selected subnets: $SELECTED_SUBNET_IDS"
log_success "Availability Zones: $SELECTED_AZ_COUNT"

if [ "$SELECTED_AZ_COUNT" -lt 2 ]; then
    log_warn "Selected subnets are in $SELECTED_AZ_COUNT AZ. Recommend at least 2 AZs for high availability."
    echo -n "  Continue anyway? [y/N]: "
    read -r CONTINUE
    if [[ ! "$CONTINUE" =~ ^[Yy]$ ]]; then
        echo "  Aborted."
        exit 0
    fi
fi

echo ""

###############################################################################
# Step 4: Validate network (no internet access)
###############################################################################
echo "============================================================================"
echo -e "  ${BOLD}STEP 3: Validate Network Configuration${NC}"
echo "============================================================================"
echo ""

log_info "Validating private subnet routing..."

# Check each subnet's route table for internet gateway
ALL_PRIVATE=true
for SUBNET_ID in $(echo "$SELECTED_SUBNET_IDS" | tr ',' ' '); do
    # Get route table for this subnet
    RT_ID=$(aws ec2 describe-route-tables \
        --filters "Name=association.subnet-id,Values=$SUBNET_ID" \
        --query 'RouteTables[0].RouteTableId' \
        --output text --region "$REGION" 2>/dev/null)

    if [ "$RT_ID" = "None" ] || [ -z "$RT_ID" ]; then
        # Use main route table
        RT_ID=$(aws ec2 describe-route-tables \
            --filters "Name=vpc-id,Values=$SELECTED_VPC" "Name=association.main,Values=true" \
            --query 'RouteTables[0].RouteTableId' \
            --output text --region "$REGION")
    fi

    # Check for internet gateway or NAT gateway routes
    HAS_IGW=$(aws ec2 describe-route-tables \
        --route-table-ids "$RT_ID" \
        --query 'RouteTables[0].Routes[?GatewayId!=`local` && GatewayId!=null].GatewayId' \
        --output json --region "$REGION" | jq '[.[] | select(startswith("igw-"))] | length')

    HAS_NAT=$(aws ec2 describe-route-tables \
        --route-table-ids "$RT_ID" \
        --query 'RouteTables[0].Routes[?NatGatewayId!=null].NatGatewayId' \
        --output json --region "$REGION" | jq 'length')

    if [ "$HAS_IGW" -gt 0 ]; then
        log_error "Subnet $SUBNET_ID has a route to an Internet Gateway (igw-*). Not private."
        ALL_PRIVATE=false
    elif [ "$HAS_NAT" -gt 0 ]; then
        log_warn "Subnet $SUBNET_ID has a NAT Gateway route. Functional but not fully isolated."
        echo "         VPC endpoints will be used instead of NAT for AWS service access."
    else
        log_success "Subnet $SUBNET_ID - private (no internet route)"
    fi
done

if [ "$ALL_PRIVATE" = false ]; then
    log_error "One or more selected subnets have internet access. Cannot deploy in non-private subnets."
    log_error "Select subnets without internet gateway routes, or remove the IGW route."
    exit 1
fi

echo ""
log_success "Network validation passed - all subnets are private"
echo ""

###############################################################################
# Step 5: Check for existing VPC endpoints
###############################################################################
echo "============================================================================"
echo -e "  ${BOLD}STEP 4: VPC Endpoint Check${NC}"
echo "============================================================================"
echo ""

log_info "Checking existing VPC endpoints..."

REQUIRED_ENDPOINTS="com.amazonaws.${REGION}.rds com.amazonaws.${REGION}.ssm com.amazonaws.${REGION}.sns com.amazonaws.${REGION}.monitoring com.amazonaws.${REGION}.states com.amazonaws.${REGION}.secretsmanager com.amazonaws.${REGION}.sts"

EXISTING_ENDPOINTS=$(aws ec2 describe-vpc-endpoints \
    --filters "Name=vpc-id,Values=$SELECTED_VPC" "Name=vpc-endpoint-state,Values=available" \
    --query 'VpcEndpoints[].ServiceName' \
    --output json --region "$REGION" | jq -r '.[]')

MISSING_ENDPOINTS=""
for EP in $REQUIRED_ENDPOINTS; do
    if echo "$EXISTING_ENDPOINTS" | grep -q "$EP"; then
        log_success "  $EP - exists"
    else
        log_warn "  $EP - will be created by CDK"
        MISSING_ENDPOINTS="${MISSING_ENDPOINTS} ${EP}"
    fi
done

if [ -n "$MISSING_ENDPOINTS" ]; then
    echo ""
    log_info "CDK will create the missing VPC endpoints (~\$7.50/endpoint/month each)."
    ENDPOINT_COUNT=$(echo "$MISSING_ENDPOINTS" | wc -w | tr -d ' ')
    MONTHLY_COST=$((ENDPOINT_COUNT * 8))
    log_info "Estimated additional cost: ~\$${MONTHLY_COST}/month for $ENDPOINT_COUNT endpoints."
fi

echo ""

###############################################################################
# Step 6: Confirm and deploy
###############################################################################
echo "============================================================================"
echo -e "  ${BOLD}DEPLOYMENT SUMMARY${NC}"
echo "============================================================================"
echo ""
echo "  Account:          $ACCOUNT_ID"
echo "  Region:           $REGION"
echo "  VPC:              $SELECTED_VPC ($SELECTED_CIDR)"
echo "  Private Subnets:  $SELECTED_SUBNET_IDS"
echo "  Availability Zones: $SELECTED_AZ_COUNT"
echo "  Notifications:    $NOTIFICATION_EMAIL"
echo "  Access:           Private only (VPC endpoints for AWS services)"
echo ""
echo "  Stacks to deploy:"
echo "    - AuroraMigrationPipeline (per-tenant pipeline: 16 Lambdas + Step Functions)"
echo "    - AuroraFleetController (fleet orchestrator: 5 Lambdas + DynamoDB + Step Functions)"
echo ""

if [ "$SKIP_CONFIRM" = false ]; then
    echo -n "  Proceed with deployment? [y/N]: "
    read -r CONFIRM
    if [[ ! "$CONFIRM" =~ ^[Yy]$ ]]; then
        echo "  Aborted."
        exit 0
    fi
fi

echo ""
log_info "Deploying CDK stacks..."
echo ""

cd "$PROJECT_DIR"

# Install dependencies
npm install --silent 2>/dev/null

# Set environment
export CDK_DEFAULT_ACCOUNT="$ACCOUNT_ID"
export CDK_DEFAULT_REGION="$REGION"
export AWS_DEFAULT_REGION="$REGION"
export AWS_REGION="$REGION"

# Build TypeScript
npx tsc

# Bootstrap CDK (idempotent)
log_info "Bootstrapping CDK..."
cdk bootstrap "aws://$ACCOUNT_ID/$REGION" 2>/dev/null || true

# Deploy
# Only pass maxLagWaitSeconds when the operator overrode it, so the pipeline
# default (4 hours, sized for ~1 TB) stays authoritative in one place.
# Note the ${arr[@]+...} guard - expanding an empty array under `set -u` is an
# error on Bash 3.2 (macOS).
EXTRA_CONTEXT=()
if [ -n "$MAX_LAG_WAIT_SECONDS" ]; then
    EXTRA_CONTEXT+=(--context "maxLagWaitSeconds=$MAX_LAG_WAIT_SECONDS")
    log_info "Replication-sync poll ceiling: ${MAX_LAG_WAIT_SECONDS}s (~$((MAX_LAG_WAIT_SECONDS / 60)) min)"
fi

log_info "Deploying stacks (this may take 3-5 minutes)..."
cdk deploy --all \
    --context notificationEmail="$NOTIFICATION_EMAIL" \
    --context vpcId="$SELECTED_VPC" \
    --context vpcCidr="$SELECTED_CIDR" \
    --context privateSubnetIds="$SELECTED_SUBNET_IDS" \
    ${EXTRA_CONTEXT[@]+"${EXTRA_CONTEXT[@]}"} \
    --require-approval never

echo ""
echo "============================================================================"
echo -e "  ${GREEN}${BOLD}DEPLOYMENT COMPLETE${NC}"
echo "============================================================================"
echo ""

# Get outputs
SF_ARN=$(aws stepfunctions list-state-machines \
    --query "stateMachines[?name=='aurora-fleet-controller'].stateMachineArn | [0]" \
    --output text --region "$REGION" 2>/dev/null || echo "NOT_FOUND")

TENANT_SM_ARN=$(aws stepfunctions list-state-machines \
    --query "stateMachines[?name=='aurora-rds-to-aurora-migration'].stateMachineArn | [0]" \
    --output text --region "$REGION" 2>/dev/null || echo "NOT_FOUND")

echo "  Fleet Controller:  $SF_ARN"
echo "  Per-Tenant SM:     $TENANT_SM_ARN"
echo "  DynamoDB Table:    aurora-fleet-manifest"
echo ""
echo "  Network:"
echo "    VPC:             $SELECTED_VPC"
echo "    Subnets:         $SELECTED_SUBNET_IDS"
echo "    Access:          Private only (no internet, VPC endpoints for AWS services)"
echo ""
echo "============================================================================"
echo -e "  ${BOLD}NEXT STEPS${NC}"
echo "============================================================================"
echo ""
echo "  1. Verify RDS instances are visible:"
echo -e "     ${CYAN}aws rds describe-db-instances --query 'DBInstances[?Engine==\`postgres\`].DBInstanceIdentifier' --region $REGION${NC}"
echo ""
echo "  2. Run fleet migration (discovery + tiered rollout):"
echo -e "     ${CYAN}./scripts/run-fleet.sh --region $REGION${NC}"
echo ""
echo "  3. Or do a dry-run first (no actual migrations):"
echo -e "     ${CYAN}./scripts/run-fleet.sh --region $REGION --dry-run${NC}"
echo ""
echo "  NOTE: First run will discover all RDS PostgreSQL instances in $REGION,"
echo "  auto-classify them by tier, and seed the DynamoDB manifest."
echo "  Review the discovery output before proceeding with actual migrations."
echo ""
echo "============================================================================"
