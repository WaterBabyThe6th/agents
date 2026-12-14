import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";
import { formatGithubOutputs, resolveReleaseChannel } from "./resolve-release-channel.mjs";

test("stable semver tag publishes latest, stable, minor and creates non-prerelease", () => {
  const res = resolveReleaseChannel({
    eventName: "push",
    ref: "refs/tags/v0.2.0",
  });
  assert.deepEqual(res, {
    channel: "stable",
    is_prerelease: false,
    publish_latest: true,
    publish_stable: true,
    publish_preview: false,
    publish_minor: true,
    create_release: true,
    tag: "v0.2.0",
    version: "0.2.0",
  });
});

test("preview semver tag publishes preview only and marks GitHub release as prerelease", () => {
  for (const tag of ["v0.2.0-preview.1", "v0.2.0-rc.1", "v0.2.0-beta.2", "v0.2.0-alpha.0"]) {
    const res = resolveReleaseChannel({
      eventName: "push",
      ref: `refs/tags/${tag}`,
    });
    assert.equal(res.channel, "preview");
    assert.equal(res.is_prerelease, true);
    assert.equal(res.publish_latest, false);
    assert.equal(res.publish_stable, false);
    assert.equal(res.publish_preview, true);
    assert.equal(res.publish_minor, false);
    assert.equal(res.create_release, true);
    assert.equal(res.tag, tag);
    assert.equal(res.version, tag.slice(1));
  }
});

test("push to dev publishes preview only without creating GitHub release", () => {
  const res = resolveReleaseChannel({
    eventName: "push",
    ref: "refs/heads/dev",
    stableBranch: "main",
    previewBranch: "dev",
  });
  assert.deepEqual(res, {
    channel: "preview",
    is_prerelease: true,
    publish_latest: false,
    publish_stable: false,
    publish_preview: true,
    publish_minor: false,
    create_release: false,
    tag: "",
    version: "",
  });
});

test("push to main publishes stable and latest without creating GitHub release", () => {
  const res = resolveReleaseChannel({
    eventName: "push",
    ref: "refs/heads/main",
    stableBranch: "main",
    previewBranch: "dev",
  });
  assert.deepEqual(res, {
    channel: "stable",
    is_prerelease: false,
    publish_latest: true,
    publish_stable: true,
    publish_preview: false,
    publish_minor: false,
    create_release: false,
    tag: "",
    version: "",
  });
});

test("workflow_dispatch defaults to preview and supports explicit stable", () => {
  const defaultPreview = resolveReleaseChannel({
    eventName: "workflow_dispatch",
    ref: "refs/heads/dev",
  });
  assert.equal(defaultPreview.channel, "preview");
  assert.equal(defaultPreview.publish_preview, true);
  assert.equal(defaultPreview.publish_latest, false);
  assert.equal(defaultPreview.publish_stable, false);
  assert.equal(defaultPreview.create_release, false);

  const explicitStable = resolveReleaseChannel({
    eventName: "workflow_dispatch",
    ref: "refs/heads/main",
    inputChannel: "stable",
    inputTag: "v0.2.0-hotfix",
  });
  assert.equal(explicitStable.channel, "stable");
  assert.equal(explicitStable.publish_latest, true);
  assert.equal(explicitStable.publish_stable, true);
  assert.equal(explicitStable.publish_preview, false);
  assert.equal(explicitStable.create_release, false);
  assert.equal(explicitStable.tag, "v0.2.0-hotfix");
  assert.equal(explicitStable.version, "0.2.0-hotfix");
});

test("runtime-* tags never overwrite latest", () => {
  const custom = resolveReleaseChannel({
    eventName: "push",
    ref: "refs/tags/runtime-20261213",
  });
  assert.equal(custom.channel, "custom");
  assert.equal(custom.publish_latest, false);
  assert.equal(custom.publish_stable, false);
  assert.equal(custom.publish_preview, false);
  assert.equal(custom.create_release, false);

  const preview = resolveReleaseChannel({
    eventName: "push",
    ref: "refs/tags/runtime-preview-1",
  });
  assert.equal(preview.channel, "preview");
  assert.equal(preview.publish_latest, false);
  assert.equal(preview.publish_stable, false);
  assert.equal(preview.publish_preview, true);
});

test("rejects malformed tags, unsupported branches, and identical channel branches", () => {
  assert.throws(() =>
    resolveReleaseChannel({ eventName: "push", ref: "refs/tags/v0.2" }),
  );
  assert.throws(() =>
    resolveReleaseChannel({ eventName: "push", ref: "refs/tags/vfoo" }),
  );
  assert.throws(() =>
    resolveReleaseChannel({ eventName: "push", ref: "refs/heads/feature/x" }),
  );
  assert.throws(() =>
    resolveReleaseChannel({
      eventName: "push",
      ref: "refs/heads/main",
      stableBranch: "main",
      previewBranch: "main",
    }),
  );
  assert.throws(() =>
    resolveReleaseChannel({
      eventName: "workflow_dispatch",
      ref: "refs/heads/main",
      inputChannel: "canary",
    }),
  );
  assert.throws(() =>
    resolveReleaseChannel({
      eventName: "workflow_dispatch",
      ref: "refs/heads/main",
      inputChannel: "preview",
      inputTag: "bad tag",
    }),
  );
});

test("formats outputs for GITHUB_OUTPUT", () => {
  const text = formatGithubOutputs({
    channel: "preview",
    publish_latest: false,
    publish_preview: true,
  });
  assert.equal(text, "channel=preview\npublish_latest=false\npublish_preview=true\n");
});

test("CLI writes resolved outputs to GITHUB_OUTPUT for dev and main", () => {
  const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), "aq-release-channel-"));
  const devOutputPath = path.join(tmpDir, "github_output_dev");
  const mainOutputPath = path.join(tmpDir, "github_output_main");
  const scriptPath = path.join(path.dirname(fileURLToPath(import.meta.url)), "resolve-release-channel.mjs");
  try {
    execFileSync(process.execPath, [scriptPath], {
      env: {
        ...process.env,
        GITHUB_EVENT_NAME: "push",
        GITHUB_REF: "refs/heads/dev",
        STABLE_BRANCH: "main",
        PREVIEW_BRANCH: "dev",
        GITHUB_OUTPUT: devOutputPath,
      },
      encoding: "utf8",
    });
    const devWritten = fs.readFileSync(devOutputPath, "utf8");
    assert.match(devWritten, /^channel=preview$/m);
    assert.match(devWritten, /^publish_latest=false$/m);
    assert.match(devWritten, /^publish_preview=true$/m);

    execFileSync(process.execPath, [scriptPath], {
      env: {
        ...process.env,
        GITHUB_EVENT_NAME: "push",
        GITHUB_REF: "refs/heads/main",
        STABLE_BRANCH: "main",
        PREVIEW_BRANCH: "dev",
        GITHUB_OUTPUT: mainOutputPath,
      },
      encoding: "utf8",
    });
    const mainWritten = fs.readFileSync(mainOutputPath, "utf8");
    assert.match(mainWritten, /^channel=stable$/m);
    assert.match(mainWritten, /^publish_latest=true$/m);
    assert.match(mainWritten, /^publish_stable=true$/m);
    assert.match(mainWritten, /^publish_preview=false$/m);
  } finally {
    fs.rmSync(tmpDir, { recursive: true, force: true });
  }
});
