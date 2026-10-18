"""
Shared constants for the migration pipeline.
"""

# EXAMPLE Region layout. Replace these Regions and concurrency limits with the
# Regions your fleet actually runs in. These values are the per-Region
# concurrency ceilings used when no manifest override is present.
REGION_CONFIG = {
    'us-east-1': {'max_concurrency_replica': 3, 'max_concurrency_cutover': 2},
    'us-west-2': {'max_concurrency_replica': 5, 'max_concurrency_cutover': 3},
    'eu-west-1': {'max_concurrency_replica': 5, 'max_concurrency_cutover': 3},
    'ap-southeast-2': {'max_concurrency_replica': 6, 'max_concurrency_cutover': 4},
}

TARGET_ENGINE_VERSION = '15.13'
AURORA_PARAM_FAMILY = 'aurora-postgresql15'
