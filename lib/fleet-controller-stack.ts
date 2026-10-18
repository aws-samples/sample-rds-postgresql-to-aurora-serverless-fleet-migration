import * as cdk from 'aws-cdk-lib';
import * as dynamodb from 'aws-cdk-lib/aws-dynamodb';
import * as lambda from 'aws-cdk-lib/aws-lambda';
import * as sfn from 'aws-cdk-lib/aws-stepfunctions';
import * as tasks from 'aws-cdk-lib/aws-stepfunctions-tasks';
import * as iam from 'aws-cdk-lib/aws-iam';
import * as sns from 'aws-cdk-lib/aws-sns';
import * as subs from 'aws-cdk-lib/aws-sns-subscriptions';
import * as logs from 'aws-cdk-lib/aws-logs';
import { Construct } from 'constructs';

export interface FleetControllerStackProps extends cdk.StackProps {
  notificationEmail: string;
  tenantStateMachineName?: string;
}

export class FleetControllerStack extends cdk.Stack {
  constructor(scope: Construct, id: string, props: FleetControllerStackProps) {
    super(scope, id, props);

    const account = this.account;
    const region = this.region;
    const tenantSmName = props.tenantStateMachineName || 'aurora-rds-to-aurora-migration';

    // ========================================================================
    // DynamoDB - Fleet Manifest
    // ========================================================================
    const fleetTable = new dynamodb.Table(this, 'FleetManifest', {
      tableName: 'aurora-fleet-manifest',
      partitionKey: { name: 'clusterId', type: dynamodb.AttributeType.STRING },
      billingMode: dynamodb.BillingMode.PAY_PER_REQUEST,
      removalPolicy: cdk.RemovalPolicy.RETAIN,
      pointInTimeRecovery: true,
    });

    fleetTable.addGlobalSecondaryIndex({
      indexName: 'region-tier-index',
      partitionKey: { name: 'region', type: dynamodb.AttributeType.STRING },
      sortKey: { name: 'tier', type: dynamodb.AttributeType.NUMBER },
      projectionType: dynamodb.ProjectionType.ALL,
    });

    fleetTable.addGlobalSecondaryIndex({
      indexName: 'region-status-index',
      partitionKey: { name: 'region', type: dynamodb.AttributeType.STRING },
      sortKey: { name: 'status', type: dynamodb.AttributeType.STRING },
      projectionType: dynamodb.ProjectionType.ALL,
    });

    // ========================================================================
    // SNS Topics
    // ========================================================================
    const successTopic = new sns.Topic(this, 'FleetSuccessTopic', {
      topicName: 'aurora-fleet-success',
    });

    const failureTopic = new sns.Topic(this, 'FleetFailureTopic', {
      topicName: 'aurora-fleet-failure',
    });

    const approvalTopic = new sns.Topic(this, 'FleetApprovalTopic', {
      topicName: 'aurora-fleet-approval',
    });

    if (props.notificationEmail) {
      successTopic.addSubscription(new subs.EmailSubscription(props.notificationEmail));
      failureTopic.addSubscription(new subs.EmailSubscription(props.notificationEmail));
      approvalTopic.addSubscription(new subs.EmailSubscription(props.notificationEmail));
    }

    // ========================================================================
    // Import per-tenant state machine
    // ========================================================================
    const tenantStateMachine = sfn.StateMachine.fromStateMachineName(
      this, 'TenantSM', tenantSmName,
    );

    // ========================================================================
    // Lambda Functions - Fleet Operations (no VPC needed)
    // ========================================================================
    const lambdaDefaults = {
      runtime: lambda.Runtime.PYTHON_3_12,
      timeout: cdk.Duration.minutes(5),
      memorySize: 256,
      environment: {
        FLEET_TABLE_NAME: fleetTable.tableName,
        TENANT_STATE_MACHINE_ARN: tenantStateMachine.stateMachineArn,
      },
    };

    const discoverRegionFn = new lambda.Function(this, 'DiscoverRegionFn', {
      ...lambdaDefaults,
      functionName: 'aurora-fleet-discover-region',
      handler: 'handler.lambda_handler',
      code: lambda.Code.fromAsset('lambda/fleet/discover_region'),
      timeout: cdk.Duration.minutes(5),
    });

    const loadManifestFn = new lambda.Function(this, 'LoadManifestFn', {
      ...lambdaDefaults,
      functionName: 'aurora-fleet-load-manifest',
      handler: 'handler.lambda_handler',
      code: lambda.Code.fromAsset('lambda/fleet/load_manifest'),
    });

    const dispatchBatchFn = new lambda.Function(this, 'DispatchBatchFn', {
      ...lambdaDefaults,
      functionName: 'aurora-fleet-dispatch-batch',
      handler: 'handler.lambda_handler',
      code: lambda.Code.fromAsset('lambda/fleet/dispatch_batch'),
      timeout: cdk.Duration.minutes(10),
    });

    const monitorBatchFn = new lambda.Function(this, 'MonitorBatchFn', {
      ...lambdaDefaults,
      functionName: 'aurora-fleet-monitor-batch',
      handler: 'handler.lambda_handler',
      code: lambda.Code.fromAsset('lambda/fleet/monitor_batch'),
    });

    const tierGateFn = new lambda.Function(this, 'TierGateFn', {
      ...lambdaDefaults,
      functionName: 'aurora-fleet-tier-gate',
      handler: 'handler.lambda_handler',
      code: lambda.Code.fromAsset('lambda/fleet/tier_gate'),
    });

    // ========================================================================
    // IAM Permissions
    // ========================================================================
    fleetTable.grantReadWriteData(discoverRegionFn);
    fleetTable.grantReadWriteData(loadManifestFn);
    fleetTable.grantReadWriteData(dispatchBatchFn);
    fleetTable.grantReadWriteData(monitorBatchFn);
    fleetTable.grantReadData(tierGateFn);

    discoverRegionFn.addToRolePolicy(new iam.PolicyStatement({
      sid: 'RDSDiscovery',
      actions: [
        'rds:DescribeDBInstances',
        'rds:DescribeDBClusters',
        'rds:ListTagsForResource',
      ],
      resources: ['*'],
    }));

    discoverRegionFn.addToRolePolicy(new iam.PolicyStatement({
      sid: 'SSMSetup',
      actions: ['ssm:GetParameter', 'ssm:PutParameter'],
      resources: [`arn:aws:ssm:*:${account}:parameter/aurora/*`],
    }));

    discoverRegionFn.addToRolePolicy(new iam.PolicyStatement({
      sid: 'STSIdentity',
      actions: ['sts:GetCallerIdentity'],
      resources: ['*'],
    }));

    tenantStateMachine.grantStartExecution(dispatchBatchFn);

    monitorBatchFn.addToRolePolicy(new iam.PolicyStatement({
      actions: ['states:DescribeExecution'],
      resources: [`arn:aws:states:*:${account}:execution:${tenantSmName}:*`],
    }));

    // ========================================================================
    // Step Functions - Fleet Controller State Machine
    // ========================================================================

    // --- Batch-level states (inside inner Map: ProcessBatches) ---
    const batchFailed = new sfn.Fail(this, 'BatchFailed', {
      error: 'BatchFailed',
      cause: 'Failure threshold exceeded or circuit breaker tripped in batch',
    });

    const dispatchBatchTask = new tasks.LambdaInvoke(this, 'DispatchBatch', {
      lambdaFunction: dispatchBatchFn,
      resultPath: '$.dispatchResult',
      payloadResponseOnly: true,
      payload: sfn.TaskInput.fromObject({
        'batch.$': '$.batch',
        'targetRegion.$': '$.targetRegion',
        'tierNum.$': '$.tierNum',
        'batchIndex.$': '$.batchIndex',
        'dryRun.$': '$.dryRun',
      }),
    });

    const waitForBatch = new sfn.Wait(this, 'WaitForBatch', {
      time: sfn.WaitTime.duration(cdk.Duration.seconds(60)),
    });

    const monitorBatchTask = new tasks.LambdaInvoke(this, 'MonitorBatch', {
      lambdaFunction: monitorBatchFn,
      resultPath: '$.monitorResult',
      payloadResponseOnly: true,
      payload: sfn.TaskInput.fromObject({
        'batchId.$': '$.dispatchResult.batchId',
        'executions.$': '$.dispatchResult.executions',
        'failureThreshold.$': '$.failureThreshold',
        'targetRegion.$': '$.targetRegion',
      }),
    });

    const evaluateBatch = new sfn.Choice(this, 'EvaluateBatch')
      .when(
        sfn.Condition.booleanEquals('$.monitorResult.circuitBreakerTripped', true),
        batchFailed,
      )
      .when(
        sfn.Condition.booleanEquals('$.monitorResult.thresholdExceeded', true),
        batchFailed,
      )
      .when(
        sfn.Condition.numberGreaterThan('$.monitorResult.running', 0),
        waitForBatch,
      )
      .otherwise(new sfn.Pass(this, 'BatchComplete'));

    waitForBatch.next(monitorBatchTask);
    monitorBatchTask.next(evaluateBatch);
    dispatchBatchTask.next(waitForBatch);

    // --- Per-batch iteration (processes one batch at a time within a tier) ---
    const batchIterator = new sfn.Map(this, 'ProcessBatches', {
      itemsPath: '$.batches',
      maxConcurrency: 1,
      resultPath: '$.batchResults',
      parameters: {
        'batch.$': '$$.Map.Item.Value',
        'batchIndex.$': '$$.Map.Item.Index',
        'targetRegion.$': '$.targetRegion',
        'tierNum.$': '$.tierNum',
        'dryRun.$': '$.dryRun',
        'failureThreshold.$': '$.failureThreshold',
      },
    });
    batchIterator.itemProcessor(dispatchBatchTask);

    // --- Tier gate (inside outer Map: ProcessTiers) ---
    const tierGateTask = new tasks.LambdaInvoke(this, 'TierGate', {
      lambdaFunction: tierGateFn,
      resultPath: '$.tierGateResult',
      payloadResponseOnly: true,
      payload: sfn.TaskInput.fromObject({
        'tierNum.$': '$.tierNum',
        'targetRegion.$': '$.targetRegion',
        'failureThreshold.$': '$.failureThreshold',
      }),
    });

    const tierFailed = new sfn.Fail(this, 'TierFailed', {
      error: 'TierGateFailed',
      cause: 'Tier gate rejected advancement - failure rate too high',
    });

    const waitForTierApproval = new tasks.SnsPublish(this, 'RequestTierApproval', {
      topic: approvalTopic,
      integrationPattern: sfn.IntegrationPattern.WAIT_FOR_TASK_TOKEN,
      message: sfn.TaskInput.fromObject({
        'taskToken': sfn.JsonPath.taskToken,
        'tierNum': sfn.JsonPath.stringAt('$.tierNum'),
        'targetRegion': sfn.JsonPath.stringAt('$.targetRegion'),
        'gateResult': sfn.JsonPath.stringAt('$.tierGateResult'),
        'message': sfn.JsonPath.format(
          'Tier {} complete in region {}. Approve to proceed to Tier {}.',
          sfn.JsonPath.stringAt('$.tierNum'),
          sfn.JsonPath.stringAt('$.targetRegion'),
          sfn.JsonPath.stringAt('$.tierGateResult.nextTierNum'),
        ),
      }),
      subject: 'Fleet Controller - Tier Approval Required',
      resultPath: '$.approvalResult',
    }).addCatch(tierFailed, { errors: ['States.Timeout'] });

    const tierApproved = new sfn.Pass(this, 'TierApproved');

    const checkTierGate = new sfn.Choice(this, 'CheckTierGate')
      .when(
        sfn.Condition.booleanEquals('$.tierGateResult.approved', false),
        tierFailed,
      )
      .when(
        sfn.Condition.booleanEquals('$.tierGateResult.requiresApproval', true),
        waitForTierApproval.next(tierApproved),
      )
      .otherwise(tierApproved);

    batchIterator.next(tierGateTask);
    tierGateTask.next(checkTierGate);

    // --- Per-tier iteration (processes tiers sequentially) ---
    const tierIterator = new sfn.Map(this, 'ProcessTiers', {
      itemsPath: '$.manifest.tiers',
      maxConcurrency: 1,
      resultPath: '$.tierResults',
      parameters: {
        'tierNum.$': '$$.Map.Item.Value.tierNum',
        'batches.$': '$$.Map.Item.Value.batches',
        'tenantCount.$': '$$.Map.Item.Value.tenantCount',
        'targetRegion.$': '$.targetRegion',
        'dryRun.$': '$.dryRun',
        'failureThreshold.$': '$.failureThreshold',
      },
    });
    tierIterator.itemProcessor(batchIterator);

    // --- Top-level error handler: catch tier/batch failures and notify ---
    const pauseRegion = new tasks.SnsPublish(this, 'PauseRegion', {
      topic: failureTopic,
      message: sfn.TaskInput.fromJsonPathAt("States.Format('Region {} paused due to failures. Review and resume.', $.targetRegion)"),
      subject: 'Fleet Controller - Region Paused',
      resultPath: sfn.JsonPath.DISCARD,
    }).next(new sfn.Fail(this, 'RegionPaused', {
      error: 'RegionPaused',
      cause: 'Failure threshold exceeded or circuit breaker tripped',
    }));

    tierIterator.addCatch(pauseRegion);

    // --- Region complete ---
    const notifyRegionSuccess = new tasks.SnsPublish(this, 'NotifyRegionSuccess', {
      topic: successTopic,
      message: sfn.TaskInput.fromJsonPathAt("States.Format('Region {} migration complete. Total tenants: {}', $.targetRegion, $.manifest.regionConfig.totalTenants)"),
      subject: 'Fleet Controller - Region Complete',
      resultPath: sfn.JsonPath.DISCARD,
    });

    const regionSucceed = new sfn.Succeed(this, 'RegionComplete');

    // --- Discover region (auto-scan RDS + seed DynamoDB) ---
    const discoverRegionTask = new tasks.LambdaInvoke(this, 'DiscoverRegion', {
      lambdaFunction: discoverRegionFn,
      resultPath: '$.discoveryResult',
      payloadResponseOnly: true,
    });

    discoverRegionTask.addCatch(
      new tasks.SnsPublish(this, 'NotifyDiscoveryFailure', {
        topic: failureTopic,
        message: sfn.TaskInput.fromJsonPathAt("States.Format('Fleet Controller failed to discover region {}', $.targetRegion)"),
        subject: 'Fleet Controller - Discovery Failed',
        resultPath: sfn.JsonPath.DISCARD,
      }).next(new sfn.Fail(this, 'DiscoveryFailed', {
        error: 'DiscoveryFailed',
        cause: 'Failed to scan region for RDS PostgreSQL instances',
      })),
    );

    // --- Load manifest ---
    const loadManifestTask = new tasks.LambdaInvoke(this, 'LoadManifest', {
      lambdaFunction: loadManifestFn,
      resultPath: '$.manifest',
      payloadResponseOnly: true,
    });

    loadManifestTask.addCatch(
      new tasks.SnsPublish(this, 'NotifyLoadFailure', {
        topic: failureTopic,
        message: sfn.TaskInput.fromJsonPathAt("States.Format('Fleet Controller failed to load manifest for region {}', $.targetRegion)"),
        subject: 'Fleet Controller - Load Manifest Failed',
        resultPath: sfn.JsonPath.DISCARD,
      }).next(new sfn.Fail(this, 'LoadManifestFailed', {
        error: 'LoadManifestFailed',
        cause: 'Failed to load fleet manifest from DynamoDB',
      })),
    );

    // --- Wire the top-level chain ---
    const definition = discoverRegionTask
      .next(loadManifestTask)
      .next(tierIterator)
      .next(notifyRegionSuccess)
      .next(regionSucceed);

    // ========================================================================
    // State Machine
    // ========================================================================
    const logGroup = new logs.LogGroup(this, 'FleetControllerLogs', {
      logGroupName: '/aws/stepfunctions/aurora-fleet-controller',
      retention: logs.RetentionDays.THREE_MONTHS,
      removalPolicy: cdk.RemovalPolicy.DESTROY,
    });

    const stateMachine = new sfn.StateMachine(this, 'FleetController', {
      stateMachineName: 'aurora-fleet-controller',
      definitionBody: sfn.DefinitionBody.fromChainable(definition),
      timeout: cdk.Duration.hours(72),
      tracingEnabled: true,
      logs: {
        destination: logGroup,
        level: sfn.LogLevel.ERROR,
      },
    });

    // ========================================================================
    // Outputs
    // ========================================================================
    new cdk.CfnOutput(this, 'FleetControllerArn', {
      value: stateMachine.stateMachineArn,
    });

    new cdk.CfnOutput(this, 'FleetTableName', {
      value: fleetTable.tableName,
    });

    new cdk.CfnOutput(this, 'FleetSuccessTopicArn', {
      value: successTopic.topicArn,
    });

    new cdk.CfnOutput(this, 'FleetFailureTopicArn', {
      value: failureTopic.topicArn,
    });

    new cdk.CfnOutput(this, 'FleetApprovalTopicArn', {
      value: approvalTopic.topicArn,
    });
  }
}
