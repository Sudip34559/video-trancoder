import {
  ReceiveMessageCommand,
  SQSClient,
  DeleteMessageCommand,
  type Message,
} from "@aws-sdk/client-sqs";
import { ECSClient, RunTaskCommand } from "@aws-sdk/client-ecs";
import { type S3Event } from "aws-lambda";
import "dotenv/config";

// Environment variable validation
function getEnvString(key: string): string {
  const value = process.env[key];
  if (!value) {
    throw new Error(`Environment variable '${key}' is required`);
  }
  return value;
}

function getEnvArray(key: string): string[] {
  const value = getEnvString(key);
  // console.log(value);

  try {
    return JSON.parse(value);
  } catch {
    throw new Error(`Environment variable '${key}' must be a valid JSON array`);
  }
}

// Configuration
const config = {
  region: process.env.AWS_REGION || "us-east-1",
  sqsUrl: getEnvString("AWS_SQS_URL"),
  ecsTaskArn: getEnvString("AWS_ECS_TASK_ARN"),
  ecsClusterArn: getEnvString("AWS_ECS_CLUSTER_ARN"),
  containerName: getEnvString("AWS_CONTAINER_NAME"),
  destBucket: getEnvString("DEST_BUCKET"),
  subnets: getEnvArray("AWS_ECS_SUBNETS"),
  securityGroups: getEnvArray("AWS_ECS_SECURITY_GROUPS"), // Fixed typo
} as const;

// AWS Client configuration
const awsCredentials =
  process.env.AWS_ACCESS_KEY_ID && process.env.AWS_SECRET_ACCESS_KEY
    ? {
        accessKeyId: process.env.AWS_ACCESS_KEY_ID,
        secretAccessKey: process.env.AWS_SECRET_ACCESS_KEY,
      }
    : undefined;

const sqsClient = new SQSClient({
  region: config.region,
  credentials: awsCredentials,
});

const ecsClient = new ECSClient({
  region: config.region,
  credentials: awsCredentials,
});

// Message processing functions
async function deleteMessage(receiptHandle: string): Promise<void> {
  await sqsClient.send(
    new DeleteMessageCommand({
      QueueUrl: config.sqsUrl,
      ReceiptHandle: receiptHandle,
    })
  );
}

function isTestMessage(message: Message): boolean {
  // Handle S3 test events properly
  if (!message.Body) return false;

  try {
    const parsed = JSON.parse(message.Body);
    return parsed.Event === "s3:TestEvent" || parsed.Type === "Notification";
  } catch {
    return false;
  }
}

async function processS3Record(bucket: string, key: string): Promise<void> {
  const runTaskCommand = new RunTaskCommand({
    taskDefinition: config.ecsTaskArn,
    cluster: config.ecsClusterArn,
    launchType: "FARGATE",
    networkConfiguration: {
      awsvpcConfiguration: {
        assignPublicIp: "ENABLED",
        subnets: config.subnets,
        securityGroups: config.securityGroups,
      },
    },
    overrides: {
      containerOverrides: [
        {
          name: config.containerName,
          environment: [
            { name: "AWS_REGION", value: config.region },
            { name: "AWS_ACCESS_KEY_ID", value: process.env.AWS_ACCESS_KEY_ID },
            {
              name: "AWS_SECRET_ACCESS_KEY",
              value: process.env.AWS_SECRET_ACCESS_KEY,
            },
            { name: "SRC_BUCKET", value: bucket },
            { name: "SRC_KEY", value: key },
            { name: "DEST_BUCKET", value: config.destBucket },
          ],
        },
      ],
    },
  });

  const response = await ecsClient.send(runTaskCommand);
  console.log(`ECS task started: ${response.tasks}`);
}

async function processMessage(message: Message): Promise<void> {
  const { MessageId, Body, ReceiptHandle } = message;

  if (!Body || !ReceiptHandle) {
    console.warn("Message missing required fields", { MessageId });
    return;
  }

  console.log("Processing message", { MessageId });

  // Handle test messages
  if (isTestMessage(message)) {
    console.log("Skipping test message", { MessageId });
    await deleteMessage(ReceiptHandle);
    return;
  }

  try {
    const event = JSON.parse(Body) as S3Event;

    // Process all S3 records
    await Promise.all(
      event.Records.map(async (record) => {
        const { bucket, object } = record.s3;
        console.log("Processing S3 object", {
          bucket: bucket.name,
          key: object.key,
        });

        await processS3Record(bucket.name, object.key);
      })
    );

    // Delete message after successful processing
    await deleteMessage(ReceiptHandle);
    console.log("Message processed successfully", { MessageId });
  } catch (error) {
    console.error("Error processing message", {
      MessageId,
      error: error instanceof Error ? error.message : String(error),
    });
    // Don't delete the message on error - let SQS retry
    throw error;
  }
}

async function pollSQS(): Promise<void> {
  const command = new ReceiveMessageCommand({
    QueueUrl: config.sqsUrl,
    MaxNumberOfMessages: 10, // Process multiple messages at once
    WaitTimeSeconds: 20, // Long polling
    VisibilityTimeout: 300, // 5 minutes for ECS task to start
  });

  try {
    const { Messages } = await sqsClient.send(command);

    if (!Messages || Messages.length === 0) {
      console.log("No messages in queue");
      return;
    }

    console.log(`Received ${Messages.length} message(s)`);

    // Process messages concurrently with error isolation
    await Promise.allSettled(
      Messages.map((message) => processMessage(message))
    );
  } catch (error) {
    console.error("Error polling SQS", {
      error: error instanceof Error ? error.message : String(error),
    });
  }
}

// Graceful shutdown handling
let isShuttingDown = false;

function gracefulShutdown(): void {
  console.log("Received shutdown signal, stopping gracefully...");
  isShuttingDown = true;
}

process.on("SIGTERM", gracefulShutdown);
process.on("SIGINT", gracefulShutdown);

// Main loop with exponential backoff on errors
async function init(): Promise<void> {
  console.log("Starting SQS consumer...");

  let errorCount = 0;
  const maxRetries = 5;

  while (!isShuttingDown) {
    try {
      await pollSQS();
      errorCount = 0; // Reset on successful poll
    } catch (error) {
      errorCount++;
      console.error(`Polling error ${errorCount}/${maxRetries}`, {
        error: error instanceof Error ? error.message : String(error),
      });

      if (errorCount >= maxRetries) {
        console.error("Max retries exceeded, exiting...");
        process.exit(1);
      }

      // Exponential backoff: 1s, 2s, 4s, 8s, 16s
      const delay = Math.min(1000 * Math.pow(2, errorCount - 1), 30000);
      console.log(`Retrying in ${delay}ms...`);
      await new Promise((resolve) => setTimeout(resolve, delay));
    }
  }

  console.log("SQS consumer stopped");
}

// Start the application
init().catch((error) => {
  console.error("Fatal error:", error);
  process.exit(1);
});
