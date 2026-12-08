#!/usr/bin/env node
// Packages MDN-Agents into deterministic content-addressed MDN-Apollo release bundles:
//   1. `mdn-agents` (`kind: "agent"`) with optional signed `ociImage` (`repo@sha256:<64hex>`) binding
//   2. `mdn-agents-packs` (`kind: "agent-pack"`, `migration.mode: "online"`, `compatibility.agents`)
// Emits canonical `mdn-apollo-release-signature-v1` envelopes compatible with MDN-Apollo `signing.mjs`.

import { execFileSync } from "node:child_process";
import {
  createHash,
  createPrivateKey,
  createPublicKey,
  sign as cryptoSign,
  verify as cryptoVerify,
} from "node:crypto";
import {
  copyFileSync,
  cpSync,
  createReadStream,
  existsSync,
  mkdirSync,
  readdirSync,
  readFileSync,
  rmSync,
  statSync,
  writeFileSync,
} from "node:fs";
import { basename, join, relative, resolve } from "node:path";
import process from "node:process";
import { gzipSync } from "node:zlib";

export const RELEASE_SIGNATURE_FORMAT = "mdn-apollo-release-signature-v1";
const RELEASE_CHANNELS = ["dev", "rc", "release"];

function releaseChannel(value = "dev") {
  if (!RELEASE_CHANNELS.includes(value)) {
    throw new Error(`Invalid Apollo release channel: ${value} (expected ${RELEASE_CHANNELS.join(", ")})`);
  }
  return value;
}

const SHA256_REGEX = /^[a-f0-9]{64}$/;
const OCI_DIGEST_REGEX = /^[a-z0-9][a-z0-9._/:+-]*@sha256:[a-f0-9]{64}$/i;

/** Deterministic canonical JSON serialization matching `MDN-Apollo/fleet-report.mjs`. */
export function canonicalJson(value) {
  if (value === null || typeof value !== "object") {
    return JSON.stringify(value);
  }
  if (Array.isArray(value)) {
    return "[" + value.map(canonicalJson).join(",") + "]";
  }
  const keys = Object.keys(value)
    .filter((key) => value[key] !== undefined)
    .sort();
  return (
    "{" +
    keys
      .map((key) => JSON.stringify(key) + ":" + canonicalJson(value[key]))
      .join(",") +
    "}"
  );
}

export function signaturePayload(envelope) {
  const { signature: _sig, ...payload } = envelope;
  return payload;
}

export function normalizeOciImage(raw) {
  if (raw === undefined || raw === null || String(raw).trim() === "") {
    return null;
  }
  const trimmed = String(raw).trim();
  if (!OCI_DIGEST_REGEX.test(trimmed)) {
    throw new Error(
      `Invalid ociImage digest reference (expected <repo>@sha256:<64hex>): ${trimmed}`,
    );
  }
  const atIdx = trimmed.lastIndexOf("@sha256:");
  return trimmed.slice(0, atIdx) + "@sha256:" + trimmed.slice(atIdx + 8).toLowerCase();
}

export async function fileSha256(filePath) {
  const hash = createHash("sha256");
  for await (const chunk of createReadStream(filePath)) {
    hash.update(chunk);
  }
  return hash.digest("hex");
}

export function buildReleaseEnvelope(metadata, { privateKeyPem = null, keyId = "publisher-default" } = {}) {
  if (!SHA256_REGEX.test(metadata.archiveDigest)) {
    throw new Error(`Invalid archiveDigest: ${metadata.archiveDigest}`);
  }
  const normalizedOci = normalizeOciImage(metadata.ociImage);
  const payload = {
    format: RELEASE_SIGNATURE_FORMAT,
    solution: metadata.solution,
    solutionVersion: metadata.solutionVersion,
    kind: metadata.kind,
    archiveDigest: metadata.archiveDigest,
    channel: releaseChannel(metadata.channel),
    foundryVersion: metadata.foundryVersion ?? null,
    dependencies: metadata.dependencies ?? {},
    compatibility: metadata.compatibility ?? null,
    migration: metadata.migration ?? null,
    ...(normalizedOci ? { ociImage: normalizedOci } : {}),
    signedAt: metadata.signedAt ?? new Date().toISOString(),
  };

  if (!privateKeyPem) {
    return {
      ...payload,
      signature: null,
    };
  }

  const bytes = Buffer.from(canonicalJson(payload), "utf8");
  const sig = cryptoSign(null, bytes, createPrivateKey(privateKeyPem)).toString("base64");
  return {
    ...payload,
    signature: {
      algorithm: "ed25519",
      keyId,
      value: sig,
    },
  };
}

export function verifyReleaseEnvelope(envelope, publicKeyPem) {
  if (!envelope?.signature?.value || envelope.signature.algorithm !== "ed25519") {
    return { valid: false, reason: "missing_or_unsupported_signature" };
  }
  const bytes = Buffer.from(canonicalJson(signaturePayload(envelope)), "utf8");
  const valid = cryptoVerify(
    null,
    bytes,
    createPublicKey(publicKeyPem),
    Buffer.from(envelope.signature.value, "base64"),
  );
  return valid ? { valid: true, keyId: envelope.signature.keyId } : { valid: false, reason: "invalid_signature" };
}

function readCargoPackageVersion(cargoTomlPath) {
  const content = readFileSync(cargoTomlPath, "utf8");
  const match = content.match(/^\[package\][\s\S]*?^version\s*=\s*"([^"]+)"/m);
  if (!match) {
    throw new Error(`Unable to parse package version from ${cargoTomlPath}`);
  }
  return match[1];
}

function majorMinorFloor(semver) {
  const match = String(semver).trim().match(/^(\d+)\.(\d+)\.(\d+)/);
  if (!match) {
    throw new Error(`Invalid semver version: ${semver}`);
  }
  return `${match[1]}.${match[2]}.0`;
}

function collectPackCatalog(packsRoot) {
  if (!existsSync(packsRoot)) {
    return [];
  }
  const entries = [];
  for (const name of readdirSync(packsRoot).sort()) {
    const packDir = join(packsRoot, name);
    if (!statSync(packDir).isDirectory()) continue;
    const manifestJson = join(packDir, "pack.json");
    const manifestToml = join(packDir, "pack.toml");
    const manifestYaml = join(packDir, "pack.yaml");
    const manifestFile = [manifestJson, manifestToml, manifestYaml].find((candidate) =>
      existsSync(candidate),
    );
    entries.push({
      id: name,
      path: `packs/${name}`,
      manifestFile: manifestFile ? relative(packsRoot, manifestFile) : null,
    });
  }
  return entries;
}

function writeOctalField(buf, offset, length, value) {
  const str = value.toString(8).padStart(length - 1, "0");
  buf.write(str, offset, length - 1, "ascii");
  buf[offset + length - 1] = 0;
}

function buildUstarHeader({ name, mode, size, typeflag }) {
  const header = Buffer.alloc(512, 0);
  let prefix = "";
  let shortName = name;
  if (Buffer.byteLength(name, "utf8") > 100) {
    const slashIdx = name.lastIndexOf("/", 154);
    if (slashIdx > 0 && Buffer.byteLength(name.slice(slashIdx + 1), "utf8") <= 100) {
      prefix = name.slice(0, slashIdx);
      shortName = name.slice(slashIdx + 1);
    } else {
      throw new Error(`Archive entry path exceeds USTAR 255-byte limit: ${name}`);
    }
  }
  header.write(shortName, 0, Math.min(100, Buffer.byteLength(shortName, "utf8")), "utf8");
  writeOctalField(header, 100, 8, mode);
  writeOctalField(header, 108, 8, 0); // uid = 0
  writeOctalField(header, 116, 8, 0); // gid = 0
  writeOctalField(header, 124, 12, size);
  writeOctalField(header, 136, 12, 0); // mtime = 0 (1970-01-01T00:00:00Z)
  header.fill(0x20, 148, 156); // checksum placeholder spaces
  header.write(typeflag, 156, 1, "ascii");
  header.write("ustar\0", 257, 6, "ascii");
  header.write("00", 263, 2, "ascii");
  if (prefix) {
    header.write(prefix, 345, Math.min(155, Buffer.byteLength(prefix, "utf8")), "utf8");
  }
  let sum = 0;
  for (let i = 0; i < 512; i += 1) sum += header[i];
  const chk = sum.toString(8).padStart(6, "0");
  header.write(chk, 148, 6, "ascii");
  header[154] = 0;
  header[155] = 0x20;
  return header;
}

function walkStageSorted(rootDir, relPrefix = "") {
  const items = [];
  for (const entry of readdirSync(rootDir).sort()) {
    const absPath = join(rootDir, entry);
    const relPath = relPrefix ? `${relPrefix}/${entry}` : entry;
    const st = statSync(absPath);
    if (st.isDirectory()) {
      items.push({ relPath: `${relPath}/`, absPath, isDir: true, mode: 0o755 });
      items.push(...walkStageSorted(absPath, relPath));
    } else if (st.isFile()) {
      const isExec = (st.mode & 0o111) !== 0;
      items.push({ relPath, absPath, isDir: false, mode: isExec ? 0o755 : 0o644 });
    }
  }
  return items;
}

function createDeterministicTarGz(stageDir, outputTarGz) {
  const blocks = [];
  for (const item of walkStageSorted(stageDir)) {
    if (item.isDir) {
      blocks.push(
        buildUstarHeader({ name: item.relPath, mode: item.mode, size: 0, typeflag: "5" }),
      );
    } else {
      const content = readFileSync(item.absPath);
      blocks.push(
        buildUstarHeader({
          name: item.relPath,
          mode: item.mode,
          size: content.length,
          typeflag: "0",
        }),
      );
      blocks.push(content);
      const rem = content.length % 512;
      if (rem !== 0) {
        blocks.push(Buffer.alloc(512 - rem, 0));
      }
    }
  }
  blocks.push(Buffer.alloc(1024, 0)); // Two 512-byte EOF blocks
  const gz = Buffer.from(gzipSync(Buffer.concat(blocks), { level: 9 }));
  // Normalize gzip header mtime (bytes 4..8 = 0) and OS byte (byte 9 = 0x03 Unix) for cross-OS determinism.
  gz.fill(0, 4, 8);
  gz[9] = 0x03;
  writeFileSync(outputTarGz, gz);
}

function parseArgs(argv) {
  const opts = {
    outDir: process.env.APOLLO_OUT_DIR || ".mdn-agents/apollo-release",
    version: process.env.APOLLO_RELEASE_VERSION || null,
    channel: process.env.APOLLO_RELEASE_CHANNEL,
    ociImage: process.env.APOLLO_OCI_IMAGE || null,
    signingKeyFile: process.env.APOLLO_PUBLISHER_PRIVATE_KEY_FILE || null,
    signingKeyPem: process.env.APOLLO_PUBLISHER_PRIVATE_KEY_PEM || null,
    verifyPublicKeyFile: null,
    keyId: process.env.APOLLO_PUBLISHER_KEY_ID || "publisher-default",
    foundryCompat: process.env.APOLLO_FOUNDRY_COMPAT || null,
    agentsCompat: process.env.APOLLO_AGENTS_COMPAT || null,
    signedAt: process.env.APOLLO_SIGNED_AT || new Date().toISOString(),
  };

  for (let i = 0; i < argv.length; i += 1) {
    const arg = argv[i];
    const next = () => {
      if (i + 1 >= argv.length) throw new Error(`Missing value for ${arg}`);
      i += 1;
      return argv[i];
    };
    if (arg === "--out-dir") opts.outDir = next();
    else if (arg === "--version") opts.version = next();
    else if (arg === "--channel") opts.channel = next();
    else if (arg === "--oci-image") opts.ociImage = next();
    else if (arg === "--signing-key") opts.signingKeyFile = next();
    else if (arg === "--verify-public-key") opts.verifyPublicKeyFile = next();
    else if (arg === "--key-id") opts.keyId = next();
    else if (arg === "--foundry-compat") opts.foundryCompat = next();
    else if (arg === "--agents-compat") opts.agentsCompat = next();
    else if (arg === "--signed-at") opts.signedAt = next();
    else if (arg === "--help" || arg === "-h") {
      console.log(
        `Usage: node scripts/pack-apollo-release.mjs [--out-dir <dir>] [--version <semver>] [--channel <${RELEASE_CHANNELS.join("|")}>] [--oci-image <repo@sha256:64hex>] [--signing-key <pem-file>] [--verify-public-key <pub-pem>] [--key-id <id>]`,
      );
      process.exit(0);
    } else {
      throw new Error(`Unknown argument: ${arg}`);
    }
  }
  return opts;
}

export async function packApolloRelease(rawOptions = {}) {
  const repoRoot = resolve(rawOptions.repoRoot || process.cwd());
  const version =
    rawOptions.version ||
    readCargoPackageVersion(join(repoRoot, "crates/mdn-agents-api/Cargo.toml"));
  const channel = releaseChannel(rawOptions.channel);
  const foundryCompat =
    typeof rawOptions.foundryCompat === "string" && rawOptions.foundryCompat.trim()
      ? rawOptions.foundryCompat.trim()
      : null;
  const agentCompatibility = foundryCompat ? { foundry: foundryCompat } : null;
  const agentsCompat = rawOptions.agentsCompat || `>=${majorMinorFloor(version)}`;
  const ociImage = normalizeOciImage(rawOptions.ociImage);
  const signedAt = rawOptions.signedAt || new Date().toISOString();
  const keyId = rawOptions.keyId || "publisher-default";
  const privateKeyPem =
    rawOptions.signingKeyPem?.trim() ||
    (rawOptions.signingKeyFile ? readFileSync(resolve(rawOptions.signingKeyFile), "utf8") : null);

  let gitRevision = "unknown";
  try {
    gitRevision = execFileSync("git", ["-C", repoRoot, "rev-parse", "HEAD"], {
      encoding: "utf8",
      stdio: ["ignore", "pipe", "ignore"],
    }).trim();
  } catch {
    // Allow packaging from exported source trees without .git
  }

  const outDir = resolve(repoRoot, rawOptions.outDir || ".mdn-agents/apollo-release");
  const stageRoot = join(outDir, ".stage");
  rmSync(outDir, { recursive: true, force: true });
  mkdirSync(stageRoot, { recursive: true });

  // 1. Stage `mdn-agents` (`kind: "agent"`)
  const agentStage = join(stageRoot, "mdn-agents");
  mkdirSync(agentStage, { recursive: true });
  for (const relPath of ["README.md", "config", "db", "schemas", "deploy/k8s", "deploy/apollo"]) {
    const src = join(repoRoot, relPath);
    if (existsSync(src)) {
      const dst = join(agentStage, relPath);
      mkdirSync(resolve(dst, ".."), { recursive: true });
      cpSync(src, dst, { recursive: true });
    }
  }
  writeFileSync(
    join(agentStage, "release-descriptor.json"),
    JSON.stringify(
      {
        solution: "mdn-agents",
        solutionVersion: version,
        kind: "agent",
        gitRevision,
        ociImage,
        compatibility: agentCompatibility,
        migration: { mode: "online", reversible: true },
        rolloutDescriptor: "deploy/apollo/rollout-descriptor.yaml",
      },
      null,
      2,
    ) + "\n",
  );

  const agentFriendlyTar = join(outDir, `mdn-agents-${version}.tar.gz`);
  createDeterministicTarGz(agentStage, agentFriendlyTar);
  const agentDigest = await fileSha256(agentFriendlyTar);
  const agentDigestTar = join(outDir, `${agentDigest}.tar.gz`);
  copyFileSync(agentFriendlyTar, agentDigestTar);

  // 2. Stage `mdn-agents-packs` (`kind: "agent-pack"`)
  const packsStage = join(stageRoot, "mdn-agents-packs");
  mkdirSync(packsStage, { recursive: true });
  for (const relPath of ["packs", "schemas"]) {
    const src = join(repoRoot, relPath);
    if (existsSync(src)) {
      cpSync(src, join(packsStage, relPath), { recursive: true });
    }
  }
  const packCatalog = collectPackCatalog(join(repoRoot, "packs"));
  writeFileSync(
    join(packsStage, "pack-catalog.json"),
    JSON.stringify(
      {
        solution: "mdn-agents-packs",
        solutionVersion: version,
        kind: "agent-pack",
        gitRevision,
        packCount: packCatalog.length,
        packs: packCatalog,
      },
      null,
      2,
    ) + "\n",
  );

  const packsFriendlyTar = join(outDir, `mdn-agents-packs-${version}.tar.gz`);
  createDeterministicTarGz(packsStage, packsFriendlyTar);
  const packsDigest = await fileSha256(packsFriendlyTar);
  const packsDigestTar = join(outDir, `${packsDigest}.tar.gz`);
  copyFileSync(packsFriendlyTar, packsDigestTar);

  rmSync(stageRoot, { recursive: true, force: true });

  // 3. Build signed-ready `mdn-apollo-release-signature-v1` envelopes
  const agentMetadata = {
    solution: "mdn-agents",
    solutionVersion: version,
    kind: "agent",
    archiveDigest: agentDigest,
    channel,
    foundryVersion: null,
    dependencies: {},
    compatibility: agentCompatibility,
    migration: { mode: "online", reversible: true },
    ...(ociImage ? { ociImage } : {}),
    signedAt,
  };
  const agentEnvelope = buildReleaseEnvelope(agentMetadata, { privateKeyPem, keyId });

  const packsMetadata = {
    solution: "mdn-agents-packs",
    solutionVersion: version,
    kind: "agent-pack",
    archiveDigest: packsDigest,
    channel,
    foundryVersion: null,
    dependencies: { "mdn-agents": `^${version}` },
    compatibility: { agents: agentsCompat },
    migration: { mode: "online", reversible: true },
    signedAt,
  };
  const packsEnvelope = buildReleaseEnvelope(packsMetadata, { privateKeyPem, keyId });

  if (rawOptions.verifyPublicKeyFile) {
    const pubPem = readFileSync(resolve(rawOptions.verifyPublicKeyFile), "utf8");
    for (const env of [agentEnvelope, packsEnvelope]) {
      const check = verifyReleaseEnvelope(env, pubPem);
      if (!check.valid) {
        throw new Error(`Signature self-check failed for ${env.solution}: ${check.reason}`);
      }
    }
  }

  writeFileSync(
    join(outDir, "mdn-agents.attestation.json"),
    JSON.stringify(agentEnvelope, null, 2) + "\n",
  );
  writeFileSync(
    join(outDir, "mdn-agents-packs.attestation.json"),
    JSON.stringify(packsEnvelope, null, 2) + "\n",
  );

  const toHubRegistration = (meta, envelope, archiveName) => ({
    solution: meta.solution,
    solutionVersion: meta.solutionVersion,
    kind: meta.kind,
    channel: meta.channel,
    archiveDigest: meta.archiveDigest,
    archiveFile: basename(archiveName),
    dependencies: meta.dependencies,
    compatibility: meta.compatibility,
    migration: meta.migration,
    ...(meta.ociImage ? { ociImage: meta.ociImage } : {}),
    artifactUploadPath: `/api/v1/artifacts/${meta.archiveDigest}`,
    hubRegistration: {
      solution: meta.solution,
      solutionVersion: meta.solutionVersion,
      kind: meta.kind,
      archiveDigest: meta.archiveDigest,
      channel: meta.channel,
      foundryVersion: meta.foundryVersion,
      dependencies: meta.dependencies,
      compatibility: meta.compatibility,
      migration: meta.migration,
      ...(meta.ociImage ? { ociImage: meta.ociImage } : {}),
      ...(envelope.signature ? { signatureEnvelope: envelope } : {}),
    },
    signatureEnvelope: envelope,
  });

  const catalog = {
    schemaVersion: "mdn-apollo-agent-catalog-v1",
    generatedAt: signedAt,
    gitRevision,
    signed: Boolean(privateKeyPem),
    releases: [
      toHubRegistration(agentMetadata, agentEnvelope, agentDigestTar),
      toHubRegistration(packsMetadata, packsEnvelope, packsDigestTar),
    ],
  };
  writeFileSync(
    join(outDir, "release-catalog.json"),
    JSON.stringify(catalog, null, 2) + "\n",
  );
  return catalog;
}

if (import.meta.url === `file://${process.argv[1]}`) {
  const opts = parseArgs(process.argv.slice(2));
  packApolloRelease(opts)
    .then((catalog) => {
      console.log(JSON.stringify(catalog, null, 2));
    })
    .catch((error) => {
      console.error(error?.stack || String(error));
      process.exit(1);
    });
}
