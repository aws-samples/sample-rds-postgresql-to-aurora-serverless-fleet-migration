"""
Step 4: Check Replication Lag
Polls Aurora cluster status until replication is synced and instance is available.

Uses an ADAPTIVE (escalating-backoff) poll schedule bounded by a total time
budget rather than a fixed poll count. This tolerates large sources (e.g. 1 TB
and above) whose initial replication catch-up can take far longer than a flat
30-minute window, while still polling frequently early so small sources finish
quickly:

    elapsed 0-30 min   -> poll every 60s
    elapsed 30-90 min  -> poll every 120s
    elapsed 90 min+    -> poll every 300s
    elapsed >= ceiling -> raise (hard timeout)

The Lambda returns `nextWaitSeconds`; the state machine's WaitForSync state reads
it dynamically (WaitTime.secondsPath) instead of a hardcoded interval.

The ceiling defaults to 4 hours and can be raised without a code change by
setting the MAX_TOTAL_WAIT_SECONDS environment variable on the Lambda (see
lib/migration-pipeline-stack.ts). Sources materially larger than 1 TB, or with
heavy write traffic during the replica build, may need a higher value.

NOTE ON SCOPE: this step confirms the Aurora replica has finished PROVISIONING
(cluster + instance report `available` and a replication source is still
attached). It does not measure WAL apply lag in bytes/seconds. For large,
write-heavy sources, confirm AuroraReplicaLag has settled in CloudWatch before
approving the cutover gate.
"""
import os
import boto3

# Total time budget before the sync is declared failed (seconds). Default 4 hours.
# Override per-deployment via the MAX_TOTAL_WAIT_SECONDS environment variable.
MAX_TOTAL_WAIT_SECONDS = int(os.environ.get('MAX_TOTAL_WAIT_SECONDS', 4 * 60 * 60))

# Escalating backoff schedule: (elapsed-threshold-seconds, poll-interval-seconds).
# Evaluated top-down; first threshold the elapsed time is below wins.
BACKOFF_SCHEDULE = [
    (30 * 60, 60),    # first 30 min: every 60s
    (90 * 60, 120),   # 30-90 min:    every 120s
]
DEFAULT_INTERVAL_SECONDS = 300  # beyond 90 min: every 300s


def next_wait_seconds(elapsed_seconds):
    """Return the poll interval to use next, based on time elapsed so far."""
    for threshold, interval in BACKOFF_SCHEDULE:
        if elapsed_seconds < threshold:
            return interval
    return DEFAULT_INTERVAL_SECONDS


def lambda_handler(event, context):
    region = event['region']
    cluster_id = event['clusterId']
    aurora_cluster_id = event.get('replicaResult', {}).get('auroraClusterId', f'{cluster_id}-aurora')
    instance_id = f'{aurora_cluster_id}-instance-1'

    prev = event.get('lagResult', {})
    poll_count = prev.get('lagPollCount', 0) + 1
    # Cumulative seconds already spent waiting between polls (0 on first call).
    elapsed_seconds = prev.get('elapsedSeconds', 0)

    # Hard timeout: enforce the total time budget, not a poll count.
    if elapsed_seconds >= MAX_TOTAL_WAIT_SECONDS:
        raise Exception(
            f'Replication sync timed out for {aurora_cluster_id} after '
            f'~{elapsed_seconds // 60} minutes ({poll_count} polls, ceiling '
            f'{MAX_TOTAL_WAIT_SECONDS // 60} min). Check cluster status manually. '
            f'For very large sources, raise MAX_TOTAL_WAIT_SECONDS or pre-stage '
            f'the replica ahead of the cutover window.'
        )

    # Interval to wait before the next poll, and the elapsed value to carry
    # forward so the next invocation knows how long it has been waiting.
    wait_seconds = next_wait_seconds(elapsed_seconds)
    next_elapsed = elapsed_seconds + wait_seconds

    rds = boto3.client('rds', region_name=region)

    # Check cluster status
    cluster_resp = rds.describe_db_clusters(DBClusterIdentifier=aurora_cluster_id)
    cluster = cluster_resp['DBClusters'][0]
    cluster_status = cluster['Status']

    # Check instance status
    try:
        inst_resp = rds.describe_db_instances(DBInstanceIdentifier=instance_id)
        instance_status = inst_resp['DBInstances'][0]['DBInstanceStatus']
    except Exception:
        instance_status = 'unknown'

    # Determine sync status
    if cluster_status == 'available' and instance_status == 'available':
        if cluster.get('ReplicationSourceIdentifier'):
            return {
                'status': 'synced',
                'clusterStatus': cluster_status,
                'instanceStatus': instance_status,
                'replicationSource': cluster['ReplicationSourceIdentifier'],
                'auroraEndpoint': cluster['Endpoint'],
                'lagPollCount': poll_count,
                'elapsedSeconds': elapsed_seconds,
                'message': 'Cluster available and replication active - ready for promotion',
            }
        else:
            return {
                'status': 'synced',
                'clusterStatus': cluster_status,
                'instanceStatus': instance_status,
                'lagPollCount': poll_count,
                'elapsedSeconds': elapsed_seconds,
                'message': 'Cluster available (already promoted or standalone)',
            }

    elif cluster_status in ('creating', 'migrating', 'preparing-data-migration', 'backing-up'):
        return {
            'status': 'syncing',
            'clusterStatus': cluster_status,
            'instanceStatus': instance_status,
            'lagPollCount': poll_count,
            'elapsedSeconds': next_elapsed,
            'nextWaitSeconds': wait_seconds,
            'message': (
                f'Still syncing (poll {poll_count}, ~{elapsed_seconds // 60} min elapsed, '
                f'next check in {wait_seconds}s): cluster={cluster_status}, instance={instance_status}'
            ),
        }

    elif cluster_status in ('failed', 'incompatible-network', 'incompatible-parameters'):
        raise Exception(f'Cluster {aurora_cluster_id} in terminal state: {cluster_status}')

    else:
        return {
            'status': 'syncing',
            'clusterStatus': cluster_status,
            'instanceStatus': instance_status,
            'lagPollCount': poll_count,
            'elapsedSeconds': next_elapsed,
            'nextWaitSeconds': wait_seconds,
            'message': (
                f'Waiting (poll {poll_count}, ~{elapsed_seconds // 60} min elapsed, '
                f'next check in {wait_seconds}s): cluster={cluster_status}, instance={instance_status}'
            ),
        }
