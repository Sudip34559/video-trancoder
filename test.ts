import { exec } from "child_process";
import { promisify } from "util";
import fs from "fs";
import path from "path";

const execAsync = promisify(exec);

const inputFile = path.resolve(__dirname, "input/video.mp4");
const outputDir = path.resolve(__dirname, "output");

const RESOLUTIONS = [
  { name: "360p", width: 640, height: 360 },
  { name: "480p", width: 854, height: 480 },
  { name: "720p", width: 1280, height: 720 },
];

// Ensure output directories exist
if (!fs.existsSync(outputDir)) fs.mkdirSync(outputDir);
RESOLUTIONS.forEach(({ name }) => {
  const resDir = path.join(outputDir, name);
  if (!fs.existsSync(resDir)) fs.mkdirSync(resDir);
});

async function transcode() {
  try {
    for (const res of RESOLUTIONS) {
      const resFolder = path.join(outputDir, res.name);
      const resPlaylist = path.join(resFolder, "index.m3u8");

      const command = `ffmpeg -i "${inputFile}" -vf scale=${res.width}:${res.height} -c:v libx264 -c:a aac -f hls -hls_time 10 -hls_playlist_type vod "${resPlaylist}"`;

      console.log(`Transcoding to ${res.name}...`);
      await execAsync(command);
      console.log(`Finished ${res.name}`);
    }

    // Generate master playlist
    const masterPlaylist = RESOLUTIONS.map(
      (res) =>
        `#EXT-X-STREAM-INF:BANDWIDTH=800000,RESOLUTION=${res.width}x${res.height}\n${res.name}/index.m3u8`
    ).join("\n");

    fs.writeFileSync(path.join(outputDir, "global.m3u8"), masterPlaylist);

    console.log("Master playlist global.m3u8 created successfully.");
  } catch (err) {
    console.error("Transcoding failed:", err);
  }
}

transcode();
