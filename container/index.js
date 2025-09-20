// node >=18 (ESM). If using CJS, adjust imports accordingly.
import {
  S3Client,
  GetObjectCommand,
  PutObjectCommand,
} from "@aws-sdk/client-s3";
import { Upload } from "@aws-sdk/lib-storage";
import { NodeHttpHandler } from "@aws-sdk/node-http-handler";
import { Readable } from "node:stream";
import {
  createWriteStream,
  mkdirSync,
  statSync,
  readdirSync,
  createReadStream,
  existsSync,
  rmSync,
} from "node:fs";
import fs from "fs/promises";
import path from "node:path";
import { spawn } from "node:child_process";
import https from "https";

// 1) Quality ladder config
const RESOLUTIONS = [
  { name: "1080p", w: 1920, h: 1080, vbitrate: "5000k", abitrate: "192k" },
  { name: "720p", w: 1280, h: 720, vbitrate: "3000k", abitrate: "128k" },
  { name: "480p", w: 854, h: 480, vbitrate: "1500k", abitrate: "96k" },
  { name: "360p", w: 640, h: 360, vbitrate: "800k", abitrate: "64k" },
];

const SRC_BUCKET = process.env.SRC_BUCKET;
const SRC_KEY = process.env.SRC_KEY; // e.g., 'uploads/video.mp4'
const DEST_BUCKET = process.env.DEST_BUCKET;
const UNIQUE_ID = Date.now().toString();
const REGION = process.env.AWS_REGION || "us-east-1"; // Default region

// console.log(
//   "AWS_ACCESS_KEY_ID:",
//   process.env.AWS_ACCESS_KEY_ID ? "SET" : "NOT SET",
//   "AWS_SECRET_ACCESS_KEY:",
//   process.env.AWS_SECRET_ACCESS_KEY ? "SET" : "NOT SET",
//   "REGION:",
//   REGION,
//   "SRC_BUCKET:",
//   SRC_BUCKET,
//   "SRC_KEY:",
//   SRC_KEY,
//   "DEST_BUCKET:",
//   DEST_BUCKET
// );

// Enhanced S3 client with better error handling
const s3 = new S3Client({
  region: REGION,
  credentials:
    process.env.AWS_ACCESS_KEY_ID && process.env.AWS_SECRET_ACCESS_KEY
      ? {
          accessKeyId: process.env.AWS_ACCESS_KEY_ID,
          secretAccessKey: process.env.AWS_SECRET_ACCESS_KEY,
        }
      : undefined,
  maxAttempts: 3,
  requestTimeout: 300000,
  requestHandler: new NodeHttpHandler({
    httpsAgent: new https.Agent({
      keepAlive: true,
      keepAliveMsecs: 30000,
      maxSockets: 50,
      timeout: 600000,
    }),
    requestTimeout: 600000,
    connectionTimeout: 15000,
  }),
});

const WORKDIR = path.resolve("original-videos");
const SRC = path.join(WORKDIR, "original.mp4");
const OUTDIR = path.resolve("videos");
const DEST_PREFIX = `${SRC_KEY.replace(/\.mp4$/, "")}/hls/`;

async function downloadFromS3() {
  if (!SRC_BUCKET || !SRC_KEY) {
    throw new Error(
      "SRC_BUCKET and SRC_KEY environment variables are required for S3 download"
    );
  }

  // console.log(SRC_KEY);

  try {
    mkdirSync(WORKDIR, { recursive: true });

    if (existsSync(SRC)) {
      console.log("Local source file already exists, skipping download");
      return;
    }

    console.log(`Downloading from S3: s3://${SRC_BUCKET}/${SRC_KEY}`);

    let res;
    try {
      res = await s3.send(
        new GetObjectCommand({
          Bucket: SRC_BUCKET,
          Key: SRC_KEY,
        })
      );
    } catch (s3Error) {
      if (s3Error.name === "NoSuchKey") {
        throw new Error(`File not found in S3: s3://${SRC_BUCKET}/${SRC_KEY}`);
      } else if (s3Error.name === "NoSuchBucket") {
        throw new Error(`Bucket not found: ${SRC_BUCKET}`);
      } else if (s3Error.name === "AccessDenied") {
        throw new Error(`Access denied to S3 bucket: ${SRC_BUCKET}`);
      }
      throw new Error(`S3 download error: ${s3Error.message}`);
    }

    const body = res.Body;
    // console.log(">>>>>>>>>", res, body);

    if (!(body instanceof Readable)) {
      throw new Error("S3 Body is not a Node Readable stream");
    }

    await new Promise((resolve, reject) => {
      const writeStream = createWriteStream(SRC);
      let downloadedBytes = 0;
      const totalBytes = res.ContentLength || 0;

      body.on("data", (chunk) => {
        downloadedBytes += chunk.length;
        if (totalBytes > 0) {
          const progress = ((downloadedBytes / totalBytes) * 100).toFixed(1);
          process.stdout.write(`\rDownload progress: ${progress}%`);
        }
      });

      body.on("error", (error) => {
        writeStream.destroy();
        if (existsSync(SRC)) {
          rmSync(SRC, { force: true });
        }
        reject(new Error(`Download stream error: ${error.message}`));
      });

      writeStream.on("error", (error) => {
        if (existsSync(SRC)) {
          rmSync(SRC, { force: true });
        }
        reject(new Error(`Write stream error: ${error.message}`));
      });

      writeStream.on("finish", () => {
        console.log("\nDownload completed successfully");
        resolve();
      });

      body.pipe(writeStream);
    });

    const stats = statSync(SRC);
    if (stats.size === 0) {
      rmSync(SRC, { force: true });
      throw new Error("Downloaded file is empty");
    }
  } catch (error) {
    console.error("Error downloading from S3:", error.message);
    throw error;
  }
}

async function createMultipleHLSStreams(inputPath, outDir) {
  if (!existsSync(inputPath)) {
    throw new Error(`Input file does not exist: ${inputPath}`);
  }

  console.log("Creating HLS streams for each resolution...");

  for (let i = 0; i < RESOLUTIONS.length; i++) {
    const resolution = RESOLUTIONS[i];
    const qualityDir = path.join(outDir, resolution.name);

    console.log(
      `\n🎬 Processing ${resolution.name} (${resolution.w}x${resolution.h})...`
    );

    await createSingleHLSStream(inputPath, qualityDir, resolution);
  }

  await createMasterPlaylist(outDir);
}

function createSingleHLSStream(inputPath, outputDir, resolution) {
  return new Promise((resolve, reject) => {
    try {
      mkdirSync(outputDir, { recursive: true });

      const args = [
        "-y",
        "-i",
        inputPath,

        // Video settings - maintain aspect ratio
        "-vf",
        `scale=${resolution.w}:${resolution.h}:force_original_aspect_ratio=decrease:flags=lanczos,pad=${resolution.w}:${resolution.h}:(ow-iw)/2:(oh-ih)/2:color=black`,

        // Video codec - optimized for web
        "-c:v",
        "libx264",
        "-preset",
        "medium",
        "-profile:v",
        "main",
        "-level",
        "4.0",
        "-pix_fmt",
        "yuv420p",

        // Bitrate settings
        "-b:v",
        resolution.vbitrate,
        "-maxrate",
        resolution.vbitrate,
        "-bufsize",
        resolution.vbitrate.replace("k", "000"),

        // Frame rate - maintain 24fps
        "-r",
        "24",
        "-g",
        "48", // GOP size (2 seconds at 24fps)
        "-keyint_min",
        "48",
        "-sc_threshold",
        "0",

        // Audio settings
        "-c:a",
        "aac",
        "-b:a",
        resolution.abitrate,
        "-ac",
        "2",
        "-ar",
        "48000",

        // HLS settings - simple and compatible
        "-f",
        "hls",
        "-hls_time",
        "4",
        "-hls_playlist_type",
        "vod",
        "-hls_flags",
        "independent_segments",
        "-hls_segment_type",
        "mpegts",
        "-hls_segment_filename",
        path.join(outputDir, "segment_%06d.ts"),
        path.join(outputDir, "playlist.m3u8"),
      ];

      console.log(
        `FFmpeg command for ${resolution.name}:`,
        `ffmpeg ${args.join(" ")}`
      );

      const ff = spawn("ffmpeg", args, {
        stdio: ["pipe", "pipe", "pipe"],
      });

      let stderrData = "";
      let lastProgress = "";

      ff.stderr.on("data", (data) => {
        const text = data.toString();
        stderrData += text;

        // Show progress
        if (text.includes("frame=") && text.includes("time=")) {
          const frameMatch = text.match(/frame=\s*(\d+)/);
          const timeMatch = text.match(/time=(\d+:\d+:\d+\.\d+)/);
          if (frameMatch && timeMatch) {
            const progress = `${resolution.name}: frame=${frameMatch[1]} time=${timeMatch[1]}`;
            if (progress !== lastProgress) {
              process.stdout.write(`\r${progress}`);
              lastProgress = progress;
            }
          }
        }
      });

      ff.on("error", (error) => {
        reject(
          new Error(`FFmpeg error for ${resolution.name}: ${error.message}`)
        );
      });

      ff.on("close", (code) => {
        console.log(); // New line

        if (code === 0) {
          // Verify output
          const playlistPath = path.join(outputDir, "playlist.m3u8");
          if (existsSync(playlistPath)) {
            console.log(`✅ ${resolution.name} completed successfully`);
            resolve();
          } else {
            reject(new Error(`Playlist not created for ${resolution.name}`));
          }
        } else {
          const errorLines = stderrData
            .split("\n")
            .filter(
              (line) =>
                line.includes("error") ||
                line.includes("Error") ||
                line.includes("failed") ||
                (line.trim().length > 0 && !line.includes("libx264"))
            )
            .slice(-5);

          reject(
            new Error(
              `FFmpeg failed for ${resolution.name}: ${errorLines.join("\n")}`
            )
          );
        }
      });
    } catch (error) {
      reject(new Error(`Setup error for ${resolution.name}: ${error.message}`));
    }
  });
}

// Create master playlist that references all quality versions
async function createMasterPlaylist(outDir) {
  console.log("\n📝 Creating master playlist...");

  const masterContent = ["#EXTM3U", "#EXT-X-VERSION:6"];

  // Add each resolution to master playlist
  RESOLUTIONS.forEach((resolution) => {
    const bandwidth =
      parseInt(resolution.vbitrate.replace("k", "000")) +
      parseInt(resolution.abitrate.replace("k", "000"));

    masterContent.push("");
    masterContent.push(
      `#EXT-X-STREAM-INF:BANDWIDTH=${bandwidth},RESOLUTION=${resolution.w}x${resolution.h},NAME="${resolution.name}"`
    );
    masterContent.push(`${resolution.name}/playlist.m3u8`);
  });

  const masterPath = path.join(outDir, "master.m3u8");

  try {
    const fs = await import("node:fs/promises");
    await fs.writeFile(masterPath, masterContent.join("\n"));
    console.log(`✅ Master playlist created: ${masterPath}`);
  } catch (error) {
    throw new Error(`Failed to create master playlist: ${error.message}`);
  }
}

// 4) Run the simplified HLS creation process
function runFfmpegHls(inputPath, outDir) {
  return new Promise(async (resolve, reject) => {
    try {
      // Verify FFmpeg is available
      const testFfmpeg = spawn("ffmpeg", ["-version"], { stdio: "pipe" });
      testFfmpeg.on("error", () => {
        reject(
          new Error(
            "FFmpeg not found. Please install FFmpeg and ensure it's in your PATH"
          )
        );
        return;
      });

      testFfmpeg.on("close", async (code) => {
        if (code !== 0) {
          reject(new Error("FFmpeg test failed"));
          return;
        }

        try {
          // Ensure input file exists and is valid
          if (!existsSync(inputPath)) {
            throw new Error(`Input file does not exist: ${inputPath}`);
          }

          const stats = statSync(inputPath);
          if (stats.size === 0) {
            throw new Error(`Input file is empty: ${inputPath}`);
          }

          mkdirSync(outDir, { recursive: true });

          console.log("🎬 Starting simplified HLS processing...");
          console.log(
            `📹 Input: ${inputPath} (${(stats.size / 1024 / 1024).toFixed(
              2
            )} MB)`
          );
          console.log(`📁 Output: ${outDir}`);
          console.log(`🎯 Target FPS: 24fps`);

          // Create all quality versions
          await createMultipleHLSStreams(inputPath, outDir);

          console.log("\n✅ All quality versions created successfully!");
          resolve();
        } catch (error) {
          console.error("Error in HLS processing:", error.message);
          reject(error);
        }
      });
    } catch (error) {
      console.error("Error in runFfmpegHls:", error.message);
      reject(error);
    }
  });
}

// 5) Recursively upload OUTDIR to DEST_BUCKET at DEST_PREFIX with enhanced error handling
async function uploadDirectoryToS3(localDir, bucket, prefix) {
  if (!bucket) {
    throw new Error("Destination bucket is required for upload");
  }

  if (!existsSync(localDir)) {
    throw new Error(`Local directory does not exist: ${localDir}`);
  }

  try {
    console.log(`Starting upload from ${localDir} to s3://${bucket}/${prefix}`);

    // Walk directory tree
    const stack = [localDir];
    const files = [];
    while (stack.length) {
      const dir = stack.pop();
      if (!existsSync(dir)) continue;

      try {
        for (const entry of readdirSync(dir)) {
          const p = path.join(dir, entry);
          try {
            const st = statSync(p);
            if (st.isDirectory()) {
              stack.push(p);
            } else if (st.isFile() && st.size > 0) {
              files.push(p);
            }
          } catch (statError) {
            console.warn(`Warning: Could not stat ${p}:`, statError.message);
          }
        }
      } catch (readError) {
        console.warn(
          `Warning: Could not read directory ${dir}:`,
          readError.message
        );
      }
    }

    if (files.length === 0) {
      throw new Error("No files found to upload");
    }

    console.log(`Found ${files.length} files to upload`);

    // Upload with enhanced error handling and retry logic
    const uploadPromises = files.map(async (filePath, index) => {
      const rel = path.relative(localDir, filePath).replace(/\\/g, "/");
      const Key = `${prefix}${rel}`;

      // Set appropriate content types
      const contentType = rel.endsWith(".m3u8")
        ? "application/vnd.apple.mpegurl"
        : rel.endsWith(".ts")
        ? "video/MP2T"
        : rel.endsWith(".m4s")
        ? "video/iso.segment"
        : rel.endsWith(".mp4")
        ? "video/mp4"
        : "application/octet-stream";

      let retries = 3;
      while (retries > 0) {
        try {
          const upload = new Upload({
            client: s3,
            params: {
              Bucket: bucket,
              Key,
              Body: createReadStream(filePath),
              ContentType: contentType,
              CacheControl: rel.endsWith(".m3u8")
                ? "no-cache"
                : "max-age=31536000",
            },
            queueSize: 4,
            leavePartsOnError: false,
          });

          await upload.done();
          console.log(
            `[${index + 1}/${files.length}] Uploaded: s3://${bucket}/${Key}`
          );
          break;
        } catch (uploadError) {
          retries--;
          if (retries === 0) {
            throw new Error(
              `Failed to upload ${filePath} after 3 attempts: ${uploadError.message}`
            );
          }
          console.warn(
            `Upload failed for ${filePath}, retrying... (${3 - retries}/3)`
          );
          await new Promise((resolve) =>
            setTimeout(resolve, 1000 * (4 - retries))
          ); // Exponential backoff
        }
      }
    });

    await Promise.all(uploadPromises);
    console.log("All files uploaded successfully");
  } catch (error) {
    console.error("Error uploading to S3:", error.message);
    throw error;
  }
}

// 6) Process local file with enhanced validation
async function processLocalFile() {
  try {
    if (!existsSync(WORKDIR)) {
      throw new Error(
        `Source directory does not exist: ${WORKDIR}. Please create it and add video files.`
      );
    }

    const videoExtensions = [
      ".mp4",
      ".mov",
      ".avi",
      ".mkv",
      ".webm",
      ".m4v",
      ".flv",
      ".wmv",
    ];
    const videoFiles = readdirSync(WORKDIR).filter((file) => {
      const ext = path.extname(file).toLowerCase();
      return videoExtensions.includes(ext);
    });

    if (videoFiles.length === 0) {
      const supportedFormats = videoExtensions.join(", ");
      throw new Error(
        `No video files found in ${WORKDIR}. Supported formats: ${supportedFormats}`
      );
    }

    // Use the first video file found
    const sourceFile = path.join(WORKDIR, videoFiles[0]);

    // Validate the source file
    const stats = statSync(sourceFile);
    if (stats.size === 0) {
      throw new Error(`Video file is empty: ${sourceFile}`);
    }

    console.log(
      `Processing local file: ${sourceFile} (${(
        stats.size /
        1024 /
        1024
      ).toFixed(2)} MB)`
    );

    if (videoFiles.length > 1) {
      console.log(
        `Note: Multiple video files found, processing only: ${videoFiles[0]}`
      );
    }

    await runFfmpegHls(sourceFile, OUTDIR);
  } catch (error) {
    console.error("Error processing local file:", error.message);
    throw error;
  }
}

async function clearFolder(folderPath) {
  try {
    const files = await fs.readdir(folderPath); // if empty, just []
    for (const file of files) {
      const filePath = path.join(folderPath, file);
      await fs.rm(filePath, { recursive: true, force: true }); // safe delete
    }
    console.log("Folder cleared (or already empty) ✅");
  } catch (err) {
    console.error("Error clearing folder:", err);
  }
}

// 7) Main function with comprehensive error handling
async function main() {
  try {
    console.log("🎬 Starting video processing pipeline...");

    // Check if we should download from S3 or process local files
    if (SRC_BUCKET && SRC_KEY) {
      console.log("📥 S3 download mode");
      await downloadFromS3();
      await runFfmpegHls(SRC, OUTDIR);
    } else {
      console.log("📂 Local file processing mode");
      await processLocalFile();
    }

    // Upload to S3 if destination bucket is configured
    if (DEST_BUCKET) {
      console.log("📤 Uploading to S3...");
      await uploadDirectoryToS3(OUTDIR, DEST_BUCKET, DEST_PREFIX);
      console.log(
        `✅ Complete! Master playlist: s3://${DEST_BUCKET}/${DEST_PREFIX}master.m3u8`
      );
    } else {
      console.log(`✅ Complete! Local output saved to: ${OUTDIR}`);
      console.log(`📺 Master playlist: ${path.join(OUTDIR, "master.m3u8")}`);
      console.log("\n📂 Folder structure:");
      RESOLUTIONS.forEach((r) => {
        console.log(`  └── ${r.name}/ (${r.w}x${r.h} at ${r.vbitrate})`);
        console.log(`      ├── playlist.m3u8`);
        console.log(`      └── segment_*.ts files`);
      });
    }
  } catch (error) {
    console.error("❌ Process failed:", error.message);

    // Cleanup on error
    try {
      if (existsSync(OUTDIR)) {
        console.log("🧹 Cleaning up output directory...");
        rmSync(OUTDIR, { recursive: true, force: true });
      }
    } catch (cleanupError) {
      console.warn(
        "Warning: Could not cleanup output directory:",
        cleanupError.message
      );
    }

    throw error;
  }
}

// 8) Execute main function with proper error handling
main()
  .then(async () => {
    console.log("🎉 Video processing completed successfully!");
    await clearFolder(WORKDIR);
    await clearFolder(OUTDIR);
    process.exit(0);
  })
  .catch(async (error) => {
    console.error("💥 Fatal error:", error.message);
    await clearFolder(WORKDIR);
    await clearFolder(OUTDIR);

    // Exit with appropriate code based on error type
    if (
      error.message.includes("not found") ||
      error.message.includes("does not exist")
    ) {
      process.exit(2); // File not found
    } else if (
      error.message.includes("Access denied") ||
      error.message.includes("credentials")
    ) {
      process.exit(3); // Permission/auth error
    } else if (error.message.includes("FFmpeg")) {
      process.exit(4); // FFmpeg error
    } else {
      process.exit(1); // General error
    }
  })
  .finally(async () => {
    await clearFolder(WORKDIR);
    await clearFolder(OUTDIR);
  });
