import { Octokit } from '@octokit/rest';
import { addPersistentContextToChildLogger, createChildLogger } from '@aws-github-runner/aws-powertools-util';
import { getParameter, putParameter } from '@aws-github-runner/aws-ssm-util';
import yn from 'yn';

import { createGithubAppAuth, createGithubInstallationAuth, createOctokitClient } from '../github/auth';
import {
  createRunner,
  hasMatchingClaim,
  listEC2Runners,
  pickInstanceTypesByScore,
  tag,
  terminateRunner,
} from './../aws/runners';
import { RunnerInputParameters } from './../aws/runners.d';
import { metricGitHubAppRateLimit } from '../github/rate-limit';
import { publishRetryMessage } from './job-retry';

const logger = createChildLogger('scale-up');

export type LambdaRunnerSource = 'scale-up-lambda' | 'pool-lambda';

export interface RunnerGroup {
  name: string;
  id: number;
}

interface EphemeralRunnerConfig {
  runnerName: string;
  runnerGroupId: number;
  runnerLabels: string[];
}

export interface ActionRequestMessage {
  id: number;
  eventType: 'check_run' | 'workflow_job';
  repositoryName: string;
  repositoryOwner: string;
  installationId: number;
  repoOwnerType: string;
  retryCounter?: number;
  // femtosense: optional claim metadata, populated from SQS MessageAttributes
  // when the message comes from the prewarm-launch-wrapper. Used to:
  //   1. tag the launched EC2 instance with ghr:claim_(run_id|job_name|matrix_key)
  //   2. let a later reactive scale-up identify the same job by tag and skip
  //   3. bypass isJobQueued for prewarm sources (the workflow_job hasn't queued yet)
  claimSource?: 'prewarm' | 'reactive';
  claimRunId?: string;
  claimJobName?: string;
  claimMatrixKey?: string;
}

export interface ActionRequestMessageSQS extends ActionRequestMessage {
  messageId: string;
}

export interface ActionRequestMessageRetry extends ActionRequestMessage {
  retryCounter: number;
}

interface CreateGitHubRunnerConfig {
  ephemeral: boolean;
  ghesBaseUrl: string;
  enableJitConfig: boolean;
  runnerLabels: string;
  runnerGroup: string;
  runnerNamePrefix: string;
  runnerOwner: string;
  runnerType: 'Org' | 'Repo';
  disableAutoUpdate: boolean;
  ssmTokenPath: string;
  ssmConfigPath: string;
  ssmParameterStoreTags: { Key: string; Value: string }[];
}

interface CreateEC2RunnerConfig {
  environment: string;
  subnets: string[];
  launchTemplateName: string;
  ec2instanceCriteria: RunnerInputParameters['ec2instanceCriteria'];
  numberOfRunners?: number;
  amiIdSsmParameterName?: string;
  tracingEnabled?: boolean;
  onDemandFailoverOnError?: string[];
  scaleErrors: string[];
  // femtosense: claim tags piped down to createInstances → CreateFleet
  // TagSpecifications for prewarm-sourced launches.
  extraTags?: { Key: string; Value: string }[];
}

function generateRunnerServiceConfig(githubRunnerConfig: CreateGitHubRunnerConfig, token: string) {
  const config = [
    `--url ${githubRunnerConfig.ghesBaseUrl ?? 'https://github.com'}/${githubRunnerConfig.runnerOwner}`,
    `--token ${token}`,
  ];

  if (githubRunnerConfig.runnerLabels) {
    config.push(`--labels ${githubRunnerConfig.runnerLabels}`.trim());
  }

  if (githubRunnerConfig.disableAutoUpdate) {
    config.push('--disableupdate');
  }

  if (githubRunnerConfig.runnerType === 'Org' && githubRunnerConfig.runnerGroup !== undefined) {
    config.push(`--runnergroup ${githubRunnerConfig.runnerGroup}`);
  }

  if (githubRunnerConfig.ephemeral) {
    config.push(`--ephemeral`);
  }

  return config;
}

export function validateSsmParameterStoreTags(tagsJson: string): { Key: string; Value: string }[] {
  try {
    const tags = JSON.parse(tagsJson);

    if (!Array.isArray(tags)) {
      throw new Error('Tags must be an array');
    }

    if (tags.length === 0) {
      return [];
    }

    tags.forEach((tag, index) => {
      if (typeof tag !== 'object' || tag === null) {
        throw new Error(`Tag at index ${index} must be an object`);
      }
      if (!tag.Key || typeof tag.Key !== 'string' || tag.Key.trim() === '') {
        throw new Error(`Tag at index ${index} has missing or invalid 'Key' property`);
      }
      if (!Object.prototype.hasOwnProperty.call(tag, 'Value') || typeof tag.Value !== 'string') {
        throw new Error(`Tag at index ${index} has missing or invalid 'Value' property`);
      }
    });

    return tags;
  } catch (err) {
    logger.error('Invalid SSM_PARAMETER_STORE_TAGS format', { error: err });
    throw new Error(`Failed to parse SSM_PARAMETER_STORE_TAGS: ${(err as Error).message}`);
  }
}

async function getGithubRunnerRegistrationToken(githubRunnerConfig: CreateGitHubRunnerConfig, ghClient: Octokit) {
  const registrationToken =
    githubRunnerConfig.runnerType === 'Org'
      ? await ghClient.actions.createRegistrationTokenForOrg({ org: githubRunnerConfig.runnerOwner })
      : await ghClient.actions.createRegistrationTokenForRepo({
          owner: githubRunnerConfig.runnerOwner.split('/')[0],
          repo: githubRunnerConfig.runnerOwner.split('/')[1],
        });

  return registrationToken.data.token;
}

function removeTokenFromLogging(config: string[]): string[] {
  const result: string[] = [];
  config.forEach((e) => {
    if (e.startsWith('--token')) {
      result.push('--token <REDACTED>');
    } else {
      result.push(e);
    }
  });
  return result;
}

export async function getInstallationId(
  githubAppClient: Octokit,
  enableOrgLevel: boolean,
  payload: ActionRequestMessage,
): Promise<number> {
  if (payload.installationId !== 0) {
    return payload.installationId;
  }

  return enableOrgLevel
    ? (
        await githubAppClient.apps.getOrgInstallation({
          org: payload.repositoryOwner,
        })
      ).data.id
    : (
        await githubAppClient.apps.getRepoInstallation({
          owner: payload.repositoryOwner,
          repo: payload.repositoryName,
        })
      ).data.id;
}

export async function isJobQueued(githubInstallationClient: Octokit, payload: ActionRequestMessage): Promise<boolean> {
  let isQueued = false;
  if (payload.eventType === 'workflow_job') {
    const jobForWorkflowRun = await githubInstallationClient.actions.getJobForWorkflowRun({
      job_id: payload.id,
      owner: payload.repositoryOwner,
      repo: payload.repositoryName,
    });
    metricGitHubAppRateLimit(jobForWorkflowRun.headers);
    isQueued = jobForWorkflowRun.data.status === 'queued';
    logger.debug(`The job ${payload.id} is${isQueued ? ' ' : 'not'} queued`);
  } else {
    throw Error(`Event ${payload.eventType} is not supported`);
  }
  return isQueued;
}

async function getRunnerGroupId(githubRunnerConfig: CreateGitHubRunnerConfig, ghClient: Octokit): Promise<number> {
  // if the runnerType is Repo, then runnerGroupId is default to 1
  let runnerGroupId: number | undefined = 1;
  if (githubRunnerConfig.runnerType === 'Org' && githubRunnerConfig.runnerGroup !== undefined) {
    let runnerGroup: string | undefined;
    // check if runner group id is already stored in SSM Parameter Store and
    // use it if it exists to avoid API call to GitHub
    try {
      runnerGroup = await getParameter(
        `${githubRunnerConfig.ssmConfigPath}/runner-group/${githubRunnerConfig.runnerGroup}`,
      );
    } catch (err) {
      logger.debug('Handling error:', err as Error);
      logger.warn(
        `SSM Parameter "${githubRunnerConfig.ssmConfigPath}/runner-group/${githubRunnerConfig.runnerGroup}"
         for Runner group ${githubRunnerConfig.runnerGroup} does not exist`,
      );
    }
    if (runnerGroup === undefined) {
      // get runner group id from GitHub
      runnerGroupId = await getRunnerGroupByName(ghClient, githubRunnerConfig);
      // store runner group id in SSM
      try {
        await putParameter(
          `${githubRunnerConfig.ssmConfigPath}/runner-group/${githubRunnerConfig.runnerGroup}`,
          runnerGroupId.toString(),
          false,
          {
            tags: githubRunnerConfig.ssmParameterStoreTags,
          },
        );
      } catch (err) {
        logger.debug('Error storing runner group id in SSM Parameter Store', err as Error);
        throw err;
      }
    } else {
      runnerGroupId = parseInt(runnerGroup);
    }
  }
  return runnerGroupId;
}

async function getRunnerGroupByName(ghClient: Octokit, githubRunnerConfig: CreateGitHubRunnerConfig): Promise<number> {
  const runnerGroups: RunnerGroup[] = await ghClient.paginate(`GET /orgs/{org}/actions/runner-groups`, {
    org: githubRunnerConfig.runnerOwner,
    per_page: 100,
  });
  const runnerGroupId = runnerGroups.find((runnerGroup) => runnerGroup.name === githubRunnerConfig.runnerGroup)?.id;

  if (runnerGroupId === undefined) {
    throw new Error(`Runner group ${githubRunnerConfig.runnerGroup} does not exist`);
  }

  return runnerGroupId;
}

export async function createRunners(
  githubRunnerConfig: CreateGitHubRunnerConfig,
  ec2RunnerConfig: CreateEC2RunnerConfig,
  numberOfRunners: number,
  ghClient: Octokit,
  source: LambdaRunnerSource = 'scale-up-lambda',
): Promise<string[]> {
  const instances = await createRunner({
    runnerType: githubRunnerConfig.runnerType,
    runnerOwner: githubRunnerConfig.runnerOwner,
    numberOfRunners,
    source,
    ...ec2RunnerConfig,
  });
  if (instances.length !== 0) {
    const failedInstances = await createStartRunnerConfig(githubRunnerConfig, instances, ghClient);

    // Terminate instances that failed to get configured to avoid waste
    if (failedInstances.length > 0) {
      logger.warn('Terminating instances that failed to get configured', {
        failedInstances,
        failedCount: failedInstances.length,
      });

      for (const instanceId of failedInstances) {
        try {
          await terminateRunner(instanceId);
        } catch (error) {
          logger.error('Failed to terminate instance', {
            instanceId,
            error: error instanceof Error ? error.message : String(error),
          });
        }
      }

      // Remove failed instances from the returned list
      return instances.filter((id) => !failedInstances.includes(id));
    }
  }

  return instances;
}

// femtosense customization: idle-aware capacity check.
// Returns runners (by GH runner id) that have the requested labels.
// Used by scaleUp() to dedup launches against existing in-flight + idle
// runners before calling CreateFleet.
interface GhRunnerState {
  id: number;
  status: string;
  busy: boolean;
}

async function listGitHubRunnersWithLabels(
  octokit: Octokit,
  runnerType: 'Org' | 'Repo',
  group: string,
  labelFilter: string[],
): Promise<GhRunnerState[]> {
  const out: GhRunnerState[] = [];
  const matches = (r: { labels: { name: string }[] }) =>
    labelFilter.every((l) => r.labels.some((rl) => rl.name === l));

  if (runnerType === 'Org') {
    const iter = octokit.paginate.iterator(octokit.actions.listSelfHostedRunnersForOrg, {
      org: group,
      per_page: 100,
    });
    for await (const { data } of iter) {
      for (const r of data) {
        if (matches(r as { labels: { name: string }[] })) {
          out.push({ id: r.id, status: r.status, busy: r.busy });
        }
      }
    }
  } else {
    const [owner, repo] = group.split('/');
    const iter = octokit.paginate.iterator(octokit.actions.listSelfHostedRunnersForRepo, {
      owner,
      repo,
      per_page: 100,
    });
    for await (const { data } of iter) {
      for (const r of data) {
        if (matches(r as { labels: { name: string }[] })) {
          out.push({ id: r.id, status: r.status, busy: r.busy });
        }
      }
    }
  }
  return out;
}

// femtosense customization: classify EC2 runners into "available" vs "busy/dead"
// to compute how much pending capacity already exists for this pool.
// "Available" = will accept the next queued job (whether currently in-flight,
// registering, or registered+idle).
export function countAvailableCapacity(
  ec2Runners: { instanceId: string; launchTime?: Date; runnerId?: string }[],
  ghRunners: GhRunnerState[],
  _bootGraceMs: number,
): number {
  // Only count runners that are CURRENTLY online && !busy. In-flight runners
  // (just-launched, not yet registered with GH) are ambiguous — they may
  // already be claimed by an earlier queued workflow_job that we can't see
  // from this scale-up invocation's view. Counting them as "available" over-
  // dedups when consecutive queued events for the same pool arrive within
  // the boot window (~90s), causing the second job to wait 5min for the
  // job_retry SQS republish.
  //
  // Trade: prewarmed runners booting when a reactive workflow_job.queued
  // webhook arrives will both launch (the prewarmed one finishes, the
  // reactive orphans for ~6min until scale-down reaps it). Cost: ~$0.024
  // per orphan, acceptable vs the engineer-time cost of under-fire.
  //
  // Idle runners (registered + !busy) are guaranteed available — they
  // cannot have been claimed without becoming busy.
  const ghById = new Map(ghRunners.map((r) => [String(r.id), r]));
  let available = 0;
  for (const ec2 of ec2Runners) {
    if (!ec2.runnerId) continue;
    const gh = ghById.get(ec2.runnerId);
    if (!gh) continue;
    if (gh.status === 'online' && gh.busy === false) {
      available++;
    }
  }
  return available;
}

export async function scaleUp(payloads: ActionRequestMessageSQS[]): Promise<string[]> {
  logger.info('Received scale up requests', {
    n_requests: payloads.length,
  });

  const enableOrgLevel = yn(process.env.ENABLE_ORGANIZATION_RUNNERS, { default: true });
  const maximumRunners = parseInt(process.env.RUNNERS_MAXIMUM_COUNT || '3');
  const runnerLabels = process.env.RUNNER_LABELS || '';
  const runnerGroup = process.env.RUNNER_GROUP_NAME || 'Default';
  const environment = process.env.ENVIRONMENT;
  const ssmTokenPath = process.env.SSM_TOKEN_PATH;
  const subnets = process.env.SUBNET_IDS.split(',');
  const instanceTypes = process.env.INSTANCE_TYPES.split(',');
  const instanceTargetCapacityType = process.env.INSTANCE_TARGET_CAPACITY_TYPE;
  const ephemeralEnabled = yn(process.env.ENABLE_EPHEMERAL_RUNNERS, { default: false });
  const enableJitConfig = yn(process.env.ENABLE_JIT_CONFIG, { default: ephemeralEnabled });
  const disableAutoUpdate = yn(process.env.DISABLE_RUNNER_AUTOUPDATE, { default: false });
  const launchTemplateName = process.env.LAUNCH_TEMPLATE_NAME;
  const instanceMaxSpotPrice = process.env.INSTANCE_MAX_SPOT_PRICE;
  const instanceAllocationStrategy = process.env.INSTANCE_ALLOCATION_STRATEGY || 'lowest-price'; // same as AWS default
  const enableJobQueuedCheck = yn(process.env.ENABLE_JOB_QUEUED_CHECK, { default: true });
  const amiIdSsmParameterName = process.env.AMI_ID_SSM_PARAMETER_NAME;
  const runnerNamePrefix = process.env.RUNNER_NAME_PREFIX || '';
  const ssmConfigPath = process.env.SSM_CONFIG_PATH || '';
  const tracingEnabled = yn(process.env.POWERTOOLS_TRACE_ENABLED, { default: false });
  const onDemandFailoverOnError = process.env.ENABLE_ON_DEMAND_FAILOVER_FOR_ERRORS
    ? (JSON.parse(process.env.ENABLE_ON_DEMAND_FAILOVER_FOR_ERRORS) as [string])
    : [];
  const ssmParameterStoreTags: { Key: string; Value: string }[] =
    process.env.SSM_PARAMETER_STORE_TAGS && process.env.SSM_PARAMETER_STORE_TAGS.trim() !== ''
      ? validateSsmParameterStoreTags(process.env.SSM_PARAMETER_STORE_TAGS)
      : [];
  const scaleErrors = JSON.parse(process.env.SCALE_ERRORS) as [string];

  const { ghesApiUrl, ghesBaseUrl } = getGitHubEnterpriseApiUrl();

  const ghAuth = await createGithubAppAuth(undefined, ghesApiUrl);
  const githubAppClient = await createOctokitClient(ghAuth.token, ghesApiUrl);

  // A map of either owner or owner/repo name to Octokit client, so we use a
  // single client per installation (set of messages), depending on how the app
  // is installed. This is for a couple of reasons:
  // - Sharing clients opens up the possibility of caching API calls.
  // - Fetching a client for an installation actually requires a couple of API
  //   calls itself, which would get expensive if done for every message in a
  //   batch.
  type MessagesWithClient = {
    messages: ActionRequestMessageSQS[];
    githubInstallationClient: Octokit;
  };

  const validMessages = new Map<string, MessagesWithClient>();
  const rejectedMessageIds = new Set<string>();
  for (const payload of payloads) {
    const { eventType, messageId, repositoryName, repositoryOwner } = payload;
    if (ephemeralEnabled && eventType !== 'workflow_job') {
      logger.warn(
        'Event is not supported in combination with ephemeral runners. Please ensure you have enabled workflow_job events.',
        { eventType, messageId },
      );

      rejectedMessageIds.add(messageId);

      continue;
    }

    if (!isValidRepoOwnerTypeIfOrgLevelEnabled(payload, enableOrgLevel)) {
      logger.warn(
        `Repository does not belong to a GitHub organization and organization runners are enabled. This is not supported. Not scaling up for this event. Not throwing error to prevent re-queueing and just ignoring the event.`,
        {
          repository: `${repositoryOwner}/${repositoryName}`,
          messageId,
        },
      );

      continue;
    }

    const key = enableOrgLevel ? payload.repositoryOwner : `${payload.repositoryOwner}/${payload.repositoryName}`;

    let entry = validMessages.get(key);

    // If we've not seen this owner/repo before, we'll need to create a GitHub
    // client for it.
    if (entry === undefined) {
      const installationId = await getInstallationId(githubAppClient, enableOrgLevel, payload);
      const ghAuth = await createGithubInstallationAuth(installationId, ghesApiUrl);
      const githubInstallationClient = await createOctokitClient(ghAuth.token, ghesApiUrl);

      entry = {
        messages: [],
        githubInstallationClient,
      };

      validMessages.set(key, entry);
    }

    entry.messages.push(payload);
  }

  const runnerType = enableOrgLevel ? 'Org' : 'Repo';

  addPersistentContextToChildLogger({
    runner: {
      ephemeral: ephemeralEnabled,
      type: runnerType,
      namePrefix: runnerNamePrefix,
      n_events: Array.from(validMessages.values()).reduce((acc, group) => acc + group.messages.length, 0),
    },
  });

  logger.info(`Received events`);

  for (const [group, { githubInstallationClient, messages }] of validMessages.entries()) {
    // Work out how much we want to scale up by.
    let scaleUp = 0;
    const queuedMessages: ActionRequestMessageSQS[] = [];

    for (const message of messages) {
      const messageLogger = logger.createChild({
        persistentKeys: {
          eventType: message.eventType,
          group,
          messageId: message.messageId,
          repository: `${message.repositoryOwner}/${message.repositoryName}`,
        },
      });

      // femtosense: prewarm-sourced messages have ClaimSource=prewarm in SQS
      // MessageAttributes. They bypass the GH "is this job queued?" check
      // because the workflow_job hasn't been queued yet (we're firing ahead
      // of the predecessor's completion). The launched instance is tagged
      // with claim metadata so the eventual reactive workflow_job.queued
      // event can identify + skip.
      if (message.claimSource === 'prewarm') {
        scaleUp++;
        queuedMessages.push(message);
        continue;
      }

      if (enableJobQueuedCheck && !(await isJobQueued(githubInstallationClient, message))) {
        messageLogger.info('No runner will be created, job is not queued.');
        continue;
      }

      // femtosense: reactive path — check if a prewarmed instance is already
      // in flight for this exact (run_id, job_name, matrix_key). If yes, skip
      // launch (prewarm will serve the job; this avoids over-fire).
      try {
        const jobInfo = await githubInstallationClient.actions.getJobForWorkflowRun({
          job_id: message.id,
          owner: message.repositoryOwner,
          repo: message.repositoryName,
        });
        const fullName = jobInfo.data.name || '';
        const parts = fullName.split(' / ');
        const baseJobName = parts[0]?.trim() || fullName;
        const matrixKey = parts.length > 1 ? parts.slice(1).join(' / ').trim() : '_default';
        const runIdStr = String(jobInfo.data.run_id || '');
        if (runIdStr && (await hasMatchingClaim(environment, runIdStr, baseJobName, matrixKey))) {
          messageLogger.info('Existing claim tag matched; prewarmed instance serves this job, skipping launch.', {
            run_id: runIdStr, base_job_name: baseJobName, matrix_key: matrixKey,
          });
          continue;
        }
      } catch (e) {
        // Fail-open: GH API error → assume no claim → proceed with launch.
        messageLogger.warn('claim-tag check failed; firing reactive launch anyway', {
          error: (e as Error).message,
        });
      }

      scaleUp++;
      queuedMessages.push(message);
    }

    if (scaleUp === 0) {
      logger.info('No runners will be created for this group, no valid messages found.');

      continue;
    }

    // femtosense customization: idle-aware scale-up.
    // Fetch both EC2 instances + GH runner state, classify available capacity
    // (in-flight + registering + registered-idle), and subtract that from
    // demand before computing how many new instances to launch.
    //
    // Upstream only used `currentRunners` as a max-cap gate, never subtracted
    // it from demand. That caused over-fire when prewarm / pool / re-deliveries
    // produced in-flight runners that the next workflow_job webhook didn't see.
    const ec2Runners = await listEC2Runners({ environment, runnerType, runnerOwner: group });
    const currentRunners = ec2Runners.length;

    const runnerLabelList = runnerLabels
      .split(',')
      .map((l) => l.trim())
      .filter((l) => l.length > 0);
    let availableCapacity = 0;
    try {
      const ghRunners = await listGitHubRunnersWithLabels(
        githubInstallationClient,
        runnerType,
        group,
        runnerLabelList,
      );
      const bootGraceMs = parseInt(process.env.RUNNER_BOOT_TIME_IN_MINUTES || '5') * 60 * 1000;
      availableCapacity = countAvailableCapacity(ec2Runners, ghRunners, bootGraceMs);
    } catch (e) {
      // Fail-open: if GH API call fails, fall back to upstream behavior
      // (no dedup) so we never starve the queue on transient GH outage.
      logger.warn('idle-aware capacity check failed; falling back to upstream demand math', {
        error: (e as Error).message,
      });
      availableCapacity = 0;
    }

    logger.info('Current runners', {
      currentRunners,
      availableCapacity,
      maximumRunners,
      scaleUp,
    });

    // Subtract existing available capacity from demand first.
    const dedupedDemand = Math.max(0, scaleUp - availableCapacity);

    // Then cap by pool max (max - currentRunners since they all count toward limit).
    const newRunners =
      maximumRunners === -1
        ? dedupedDemand
        : Math.min(dedupedDemand, Math.max(0, maximumRunners - currentRunners));

    // missingInstanceCount = jobs we can't fulfill (neither dedup absorption nor fresh launch).
    // Same semantics as upstream — those messages get republished for retry.
    const missingInstanceCount = Math.max(0, scaleUp - availableCapacity - newRunners);

    if (missingInstanceCount > 0) {
      logger.info('Not all runners will be created for this group, maximum number of runners reached.', {
        desiredNewRunners: scaleUp,
      });

      if (ephemeralEnabled) {
        // This removes `missingInstanceCount` items from the start of the array
        // so that, if we retry more messages later, we pick fresh ones.
        const removedMessages = messages.splice(0, missingInstanceCount);
        removedMessages.forEach(({ messageId }) => rejectedMessageIds.add(messageId));
      }

      // No runners will be created, so skip calling the EC2 API.
      if (newRunners <= 0) {
        // Publish retry messages for messages that are not rejected
        for (const message of queuedMessages) {
          if (!rejectedMessageIds.has(message.messageId)) {
            await publishRetryMessage(message as ActionRequestMessageRetry);
          }
        }
        continue;
      }
    }

    logger.info(`Attempting to launch new runners`, {
      newRunners,
    });

    // femtosense: reorder the priority list so the most spot-available type
    // (placement score >= threshold) leads, with the rest as in-fleet fallback.
    // Fail-open: returns the original order on any error/throttle/no-score.
    const orderedInstanceTypes = await pickInstanceTypesByScore(instanceTypes, newRunners);

    // femtosense: split prewarm-sourced from reactive in the queue. Prewarm
    // messages each launch their own instance with claim_* TagSpecifications
    // (CreateFleet applies tags atomically — no post-launch tag race).
    // Reactive messages share a single batched CreateFleet call as before.
    const prewarmMessages = queuedMessages.filter((m) => m.claimSource === 'prewarm');
    const reactiveCount = Math.max(0, newRunners - prewarmMessages.length);
    const instances: string[] = [];

    for (const pmsg of prewarmMessages) {
      const claimTags = [
        { Key: 'ghr:claim_run_id', Value: pmsg.claimRunId || '' },
        { Key: 'ghr:claim_job_name', Value: pmsg.claimJobName || '' },
        { Key: 'ghr:claim_matrix_key', Value: pmsg.claimMatrixKey || '_default' },
      ];
      try {
        const prewarmInstances = await createRunners(
          {
            ephemeral: ephemeralEnabled,
            enableJitConfig,
            ghesBaseUrl,
            runnerLabels,
            runnerGroup,
            runnerNamePrefix,
            runnerOwner: group,
            runnerType,
            disableAutoUpdate,
            ssmTokenPath,
            ssmConfigPath,
            ssmParameterStoreTags,
          },
          {
            ec2instanceCriteria: {
              instanceTypes: orderedInstanceTypes,
              targetCapacityType: instanceTargetCapacityType,
              maxSpotPrice: instanceMaxSpotPrice,
              instanceAllocationStrategy: instanceAllocationStrategy,
            },
            environment,
            launchTemplateName,
            subnets,
            amiIdSsmParameterName,
            tracingEnabled,
            onDemandFailoverOnError,
            scaleErrors,
            extraTags: claimTags,
          },
          1,
          githubInstallationClient,
          'scale-up-lambda',
        );
        instances.push(...prewarmInstances);
      } catch (e) {
        logger.warn('Prewarm launch failed', { error: (e as Error).message, claim: claimTags });
      }
    }

    if (reactiveCount > 0) {
      const reactiveInstances = await createRunners(
        {
          ephemeral: ephemeralEnabled,
          enableJitConfig,
          ghesBaseUrl,
          runnerLabels,
          runnerGroup,
          runnerNamePrefix,
          runnerOwner: group,
          runnerType,
          disableAutoUpdate,
          ssmTokenPath,
          ssmConfigPath,
          ssmParameterStoreTags,
        },
        {
          ec2instanceCriteria: {
            instanceTypes: orderedInstanceTypes,
            targetCapacityType: instanceTargetCapacityType,
            maxSpotPrice: instanceMaxSpotPrice,
            instanceAllocationStrategy: instanceAllocationStrategy,
          },
          environment,
          launchTemplateName,
          subnets,
          amiIdSsmParameterName,
          tracingEnabled,
          onDemandFailoverOnError,
          scaleErrors,
        },
        reactiveCount,
        githubInstallationClient,
        'scale-up-lambda',
      );
      instances.push(...reactiveInstances);
    }

    // Not all runners we wanted were created, let's reject enough items so that
    // number of entries will be retried.
    if (instances.length !== newRunners) {
      const failedInstanceCount = newRunners - instances.length;

      logger.warn('Some runners failed to be created, rejecting some messages so the requests are retried', {
        wanted: newRunners,
        got: instances.length,
        failedInstanceCount,
      });

      const failedMessages = messages.slice(0, failedInstanceCount);
      failedMessages.forEach(({ messageId }) => rejectedMessageIds.add(messageId));
    }

    // Publish retry messages for messages that are not rejected
    for (const message of queuedMessages) {
      if (!rejectedMessageIds.has(message.messageId)) {
        await publishRetryMessage(message as ActionRequestMessageRetry);
      }
    }
  }

  return Array.from(rejectedMessageIds);
}

export function getGitHubEnterpriseApiUrl() {
  const ghesBaseUrl = process.env.GHES_URL;
  let ghesApiUrl = '';
  if (ghesBaseUrl) {
    const url = new URL(ghesBaseUrl);
    const domain = url.hostname;
    if (domain.endsWith('.ghe.com')) {
      // Data residency: Prepend 'api.'
      ghesApiUrl = `https://api.${domain}`;
    } else {
      // GitHub Enterprise Server: Append '/api/v3'
      ghesApiUrl = `${ghesBaseUrl}/api/v3`;
    }
  }
  logger.debug(`Github Enterprise URLs: api_url - ${ghesApiUrl}; base_url - ${ghesBaseUrl}`);
  return { ghesApiUrl, ghesBaseUrl };
}

/**
 * Creates the start configuration for runner instances by either generating JIT configs
 * or registration tokens.
 *
 * @returns Array of instance IDs that failed to get configured
 */
async function createStartRunnerConfig(
  githubRunnerConfig: CreateGitHubRunnerConfig,
  instances: string[],
  ghClient: Octokit,
): Promise<string[]> {
  if (githubRunnerConfig.enableJitConfig && githubRunnerConfig.ephemeral) {
    return await createJitConfig(githubRunnerConfig, instances, ghClient);
  } else {
    return await createRegistrationTokenConfig(githubRunnerConfig, instances, ghClient);
  }
}

function isValidRepoOwnerTypeIfOrgLevelEnabled(payload: ActionRequestMessage, enableOrgLevel: boolean): boolean {
  return !(enableOrgLevel && payload.repoOwnerType !== 'Organization');
}

function addDelay(instances: string[]) {
  const delay = async (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));
  const ssmParameterStoreMaxThroughput = 40;
  const isDelay = instances.length >= ssmParameterStoreMaxThroughput;
  return { isDelay, delay };
}

/**
 * Creates registration token configuration for non-ephemeral runners.
 *
 * @returns Empty array (this configuration method does not have failure cases)
 */
async function createRegistrationTokenConfig(
  githubRunnerConfig: CreateGitHubRunnerConfig,
  instances: string[],
  ghClient: Octokit,
): Promise<string[]> {
  const { isDelay, delay } = addDelay(instances);
  const token = await getGithubRunnerRegistrationToken(githubRunnerConfig, ghClient);
  const runnerServiceConfig = generateRunnerServiceConfig(githubRunnerConfig, token);

  logger.debug('Runner service config for non-ephemeral runners', {
    runner_service_config: removeTokenFromLogging(runnerServiceConfig),
  });

  for (const instance of instances) {
    await putParameter(`${githubRunnerConfig.ssmTokenPath}/${instance}`, runnerServiceConfig.join(' '), true, {
      tags: [{ Key: 'InstanceId', Value: instance }, ...githubRunnerConfig.ssmParameterStoreTags],
    });
    if (isDelay) {
      // Delay to prevent AWS ssm rate limits by being within the max throughput limit
      await delay(25);
    }
  }

  return [];
}

async function tagRunnerId(instanceId: string, runnerId: string): Promise<void> {
  try {
    await tag(instanceId, [{ Key: 'ghr:github_runner_id', Value: runnerId }]);
  } catch (e) {
    logger.error(`Failed to mark runner '${instanceId}' with ${runnerId}.`, { error: e });
  }
}

/**
 * Creates JIT (Just-In-Time) configuration for ephemeral runners.
 * Continues processing remaining instances even if some fail.
 *
 * @returns Array of instance IDs that failed to get JIT configuration
 */
async function createJitConfig(
  githubRunnerConfig: CreateGitHubRunnerConfig,
  instances: string[],
  ghClient: Octokit,
): Promise<string[]> {
  const runnerGroupId = await getRunnerGroupId(githubRunnerConfig, ghClient);
  const { isDelay, delay } = addDelay(instances);
  const runnerLabels = githubRunnerConfig.runnerLabels.split(',');
  const failedInstances: string[] = [];

  logger.debug(`Runner group id: ${runnerGroupId}`);
  logger.debug(`Runner labels: ${runnerLabels}`);
  for (const instance of instances) {
    try {
      // generate jit config for runner registration
      const ephemeralRunnerConfig: EphemeralRunnerConfig = {
        runnerName: `${githubRunnerConfig.runnerNamePrefix}${instance}`,
        runnerGroupId: runnerGroupId,
        runnerLabels: runnerLabels,
      };
      logger.debug(`Runner name: ${ephemeralRunnerConfig.runnerName}`);
      const runnerConfig =
        githubRunnerConfig.runnerType === 'Org'
          ? await ghClient.actions.generateRunnerJitconfigForOrg({
              org: githubRunnerConfig.runnerOwner,
              name: ephemeralRunnerConfig.runnerName,
              runner_group_id: ephemeralRunnerConfig.runnerGroupId,
              labels: ephemeralRunnerConfig.runnerLabels,
            })
          : await ghClient.actions.generateRunnerJitconfigForRepo({
              owner: githubRunnerConfig.runnerOwner.split('/')[0],
              repo: githubRunnerConfig.runnerOwner.split('/')[1],
              name: ephemeralRunnerConfig.runnerName,
              runner_group_id: ephemeralRunnerConfig.runnerGroupId,
              labels: ephemeralRunnerConfig.runnerLabels,
            });

      metricGitHubAppRateLimit(runnerConfig.headers);

      // tag the EC2 instance with the Github runner id
      await tagRunnerId(instance, runnerConfig.data.runner.id.toString());

      // store jit config in ssm parameter store
      logger.debug('Runner JIT config for ephemeral runner generated.', {
        instance: instance,
      });
      await putParameter(`${githubRunnerConfig.ssmTokenPath}/${instance}`, runnerConfig.data.encoded_jit_config, true, {
        tags: [{ Key: 'InstanceId', Value: instance }, ...githubRunnerConfig.ssmParameterStoreTags],
      });
      if (isDelay) {
        // Delay to prevent AWS ssm rate limits by being within the max throughput limit
        await delay(25);
      }
    } catch (error) {
      failedInstances.push(instance);
      logger.warn('Failed to create JIT config for instance, continuing with remaining instances', {
        instance: instance,
        error: error instanceof Error ? error.message : String(error),
      });
    }
  }

  if (failedInstances.length > 0) {
    logger.error('Failed to create JIT config for some instances', {
      failedInstances: failedInstances,
      totalInstances: instances.length,
      successfulInstances: instances.length - failedInstances.length,
    });
  }

  return failedInstances;
}
