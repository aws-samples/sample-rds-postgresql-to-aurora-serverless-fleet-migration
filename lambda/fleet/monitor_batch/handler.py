"""
Monitor a batch of child Step Functions executions.
Polls each execution, updates DynamoDB, evaluates failure threshold and circuit breaker.
"""
import os
import boto3
from datetime import datetime, timezone


FLEET_TABLE = os.environ['FLEET_TABLE_NAME']

SFN_TERMINAL = {'SUCCEEDED', 'FAILED', 'TIMED_OUT', 'ABORTED'}
SFN_TO_FLEET = {
    'RUNNING': 'running',
    'SUCCEEDED': 'succeeded',
    'FAILED': 'failed',
    'TIMED_OUT': 'failed',
    'ABORTED': 'failed',
}


def lambda_handler(event, context):
    batch_id = event['batchId']
    executions = event['executions']
    failure_threshold = event.get('failureThreshold', 0.10)
    target_region = event['targetRegion']

    sf = boto3.client('stepfunctions', region_name=target_region)
    dynamodb = boto3.resource('dynamodb')
    table = dynamodb.Table(FLEET_TABLE)

    now = datetime.now(timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ')

    running = 0
    succeeded = 0
    failed = 0
    failures = []

    for ex in executions:
        cluster_id = ex['clusterId']
        execution_arn = ex['executionArn']

        try:
            resp = sf.describe_execution(executionArn=execution_arn)
        except Exception as e:
            failures.append({'clusterId': cluster_id, 'error': str(e)})
            failed += 1
            continue

        sfn_status = resp['status']
        fleet_status = SFN_TO_FLEET.get(sfn_status, 'running')

        if sfn_status in SFN_TERMINAL:
            update_expr = 'SET #s = :s, completedAt = :ts'
            expr_vals = {':s': fleet_status, ':ts': now}

            if sfn_status != 'SUCCEEDED':
                error_msg = ''
                try:
                    output = resp.get('output', '{}')
                    import json
                    out = json.loads(output)
                    error_msg = out.get('error', {}).get('Cause', str(out.get('error', '')))[:500]
                except Exception:
                    error_msg = resp.get('error', sfn_status)
                update_expr += ', #err = :err'
                expr_vals[':err'] = error_msg
                failures.append({'clusterId': cluster_id, 'error': error_msg[:200]})
                failed += 1
            else:
                succeeded += 1

            table.update_item(
                Key={'clusterId': cluster_id},
                UpdateExpression=update_expr,
                ExpressionAttributeNames={'#s': 'status', '#err': 'error'} if '#err' in update_expr else {'#s': 'status'},
                ExpressionAttributeValues=expr_vals,
            )
        else:
            running += 1

    total_completed = succeeded + failed
    failure_rate = failed / total_completed if total_completed > 0 else 0.0
    threshold_exceeded = failure_rate > failure_threshold and total_completed >= 2

    circuit_breaker_tripped = False
    circuit_breaker_reason = None
    if failed >= 3:
        circuit_breaker_tripped = True
        circuit_breaker_reason = f"{failed} failures in batch {batch_id}"

    return {
        'batchId': batch_id,
        'total': len(executions),
        'completed': total_completed,
        'succeeded': succeeded,
        'failed': failed,
        'running': running,
        'failureRate': round(failure_rate, 4),
        'thresholdExceeded': threshold_exceeded,
        'circuitBreakerTripped': circuit_breaker_tripped,
        'circuitBreakerReason': circuit_breaker_reason,
        'failures': failures[:10],
    }
