import fs from "node:fs";
import path from "node:path";
import process from "node:process";
import { fileURLToPath } from "node:url";

const STABLE_TAG_RE = /^v(\d+\.\d+\.\d+)$/;
const PRERELEASE_TAG_RE = /^v(\d+\.\d+\.\d+-[0-9A-Za-z.-]+)$/;
const RUNTIME_TAG_RE = /^runtime-([0-9A-Za-z._-]+)$/;
const CUSTOM_TAG_RE = /^[0-9A-Za-z][0-9A-Za-z._-]{0,127}$/;

function validateCustomTag(rawTag) {
  const tag = (rawTag ?? "").trim();
  if (!tag) {
    return "";
  }
  if (!CUSTOM_TAG_RE.test(tag)) {
    throw new Error(`Invalid custom tag "${tag}": must match ${CUSTOM_TAG_RE}`);
  }
  return tag;
}

function versionFromTag(tag) {
  if (!tag) {
    return "";
  }
  return tag.startsWith("v") ? tag.slice(1) : tag;
}

export function resolveReleaseChannel({
  eventName,
  ref,
  stableBranch = "main",
  previewBranch = "dev",
  inputChannel = "",
  inputTag = "",
}) {
  const event = (eventName ?? "").trim();
  const gitRef = (ref ?? "").trim();
  const stableRefBranch = (stableBranch ?? "main").trim() || "main";
  const previewRefBranch = (previewBranch ?? "dev").trim() || "dev";

  if (stableRefBranch === previewRefBranch) {
    throw new Error(`Stable and preview branches must differ (both set to "${stableRefBranch}")`);
  }

  if (event === "workflow_dispatch") {
    const channel = (inputChannel ?? "").trim() || "preview";
    if (channel !== "preview" && channel !== "stable") {
      throw new Error(`Unsupported workflow_dispatch channel "${channel}": expected "preview" or "stable"`);
    }
    const tag = validateCustomTag(inputTag);
    const isStable = channel === "stable";
    return {
      channel,
      is_prerelease: !isStable,
      publish_latest: isStable,
      publish_stable: isStable,
      publish_preview: !isStable,
      publish_minor: false,
      create_release: false,
      tag,
      version: versionFromTag(tag),
    };
  }

  if (gitRef.startsWith("refs/tags/")) {
    const tagName = gitRef.slice("refs/tags/".length);
    const stableMatch = STABLE_TAG_RE.exec(tagName);
    if (stableMatch) {
      return {
        channel: "stable",
        is_prerelease: false,
        publish_latest: true,
        publish_stable: true,
        publish_preview: false,
        publish_minor: true,
        create_release: true,
        tag: tagName,
        version: stableMatch[1],
      };
    }

    const prereleaseMatch = PRERELEASE_TAG_RE.exec(tagName);
    if (prereleaseMatch) {
      return {
        channel: "preview",
        is_prerelease: true,
        publish_latest: false,
        publish_stable: false,
        publish_preview: true,
        publish_minor: false,
        create_release: true,
        tag: tagName,
        version: prereleaseMatch[1],
      };
    }

    if (RUNTIME_TAG_RE.test(tagName)) {
      const isPreviewRuntime = tagName === "runtime-preview" || tagName.startsWith("runtime-preview-");
      return {
        channel: isPreviewRuntime ? "preview" : "custom",
        is_prerelease: isPreviewRuntime,
        publish_latest: false,
        publish_stable: false,
        publish_preview: isPreviewRuntime,
        publish_minor: false,
        create_release: false,
        tag: tagName,
        version: tagName,
      };
    }

    throw new Error(
      `Unsupported release tag "${tagName}": use vX.Y.Z for stable, vX.Y.Z-preview.N (or -rc.N/-beta.N) for preview, or runtime-* for runtime-only tags`,
    );
  }

  if (gitRef === `refs/heads/${previewRefBranch}`) {
    return {
      channel: "preview",
      is_prerelease: true,
      publish_latest: false,
      publish_stable: false,
      publish_preview: true,
      publish_minor: false,
      create_release: false,
      tag: "",
      version: "",
    };
  }

  if (gitRef === `refs/heads/${stableRefBranch}`) {
    return {
      channel: "stable",
      is_prerelease: false,
      publish_latest: true,
      publish_stable: true,
      publish_preview: false,
      publish_minor: false,
      create_release: false,
      tag: "",
      version: "",
    };
  }

  throw new Error(`Unsupported release trigger: event="${event}", ref="${gitRef}"`);
}

export function formatGithubOutputs(result) {
  return Object.entries(result)
    .map(([key, value]) => `${key}=${String(value)}`)
    .join("\n")
    .concat("\n");
}

function runCli() {
  const result = resolveReleaseChannel({
    eventName: process.env.GITHUB_EVENT_NAME ?? "",
    ref: process.env.GITHUB_REF ?? "",
    stableBranch: process.env.STABLE_BRANCH ?? process.env.DEFAULT_BRANCH ?? "main",
    previewBranch: process.env.PREVIEW_BRANCH ?? "dev",
    inputChannel: process.env.INPUT_CHANNEL ?? "",
    inputTag: process.env.INPUT_TAG ?? "",
  });
  const formatted = formatGithubOutputs(result);
  const outputPath = process.env.GITHUB_OUTPUT;
  if (outputPath) {
    fs.appendFileSync(outputPath, formatted, "utf8");
  }
  process.stdout.write(formatted);
}

const isDirectEntry =
  process.argv[1] && path.resolve(process.argv[1]) === path.resolve(fileURLToPath(import.meta.url));

if (isDirectEntry) {
  runCli();
}
