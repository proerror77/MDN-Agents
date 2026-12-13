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
  lstatSync,
  mkdirSync,
  readdirSync,
  readFileSync,
  rmSync,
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
const SAFE_ID_REGEX = /^[a-z0-9][a-z0-9_.:-]{0,127}$/i;
const EVOLVE_DELIVERY_MODES = new Set(["artifact_backed", "behavior_config_only"]);
const ALLOWED_EVOLVE_PROVENANCE_KEYS = new Set([
  "candidate_digest",
  "proposal_id",
  "eval_run_id",
  "holdout_eval_run_id",
  "agent_version_id",
  "delivery_mode",
]);
const OCI_DIGEST_REGEX = /^[a-z0-9][a-z0-9._/:+-]*@sha256:[a-f0-9]{64}$/i;

/**
 * Strictly validates Apollo PR #14's 6-key canonical snake_case `evolve_provenance` schema.
 * Rejects unknown keys, `sha256:`-prefixed digests, invalid IDs, and unsupported delivery modes.
 */
export function validateEvolveProvenance(raw) {
  if (raw === undefined || raw === null) {
    return null;
  }
  if (typeof raw !== "object" || Array.isArray(raw)) {
    throw new Error("invalid_evolve_provenance: evolve_provenance must be a JSON object");
  }
  for (const key of Object.keys(raw)) {
    if (!ALLOWED_EVOLVE_PROVENANCE_KEYS.has(key)) {
      throw new Error(`invalid_evolve_provenance: unknown field '${key}' (only canonical 6-key snake_case allowlist is permitted)`);
    }
  }
  const own = (key) => (Object.hasOwn(raw, key) ? raw[key] : undefined);
  const candidateDigest = own("candidate_digest");
  if (typeof candidateDigest !== "string" || !SHA256_REGEX.test(candidateDigest)) {
    throw new Error(
      "invalid_evolve_provenance: candidate_digest must be a 64-character lowercase hex SHA-256 digest without sha256: prefix",
    );
  }
  const requireSafeId = (value, label) => {
    if (typeof value !== "string" || !SAFE_ID_REGEX.test(value.trim())) {
      throw new Error(
        `invalid_evolve_provenance: ${label} must be a safe identifier (1-128 chars matching [a-zA-Z0-9_.:-])`,
      );
    }
    return value.trim();
  };
  const optionalSafeId = (value, label) => {
    if (value === undefined || value === null || value === "") {
      return null;
    }
    return requireSafeId(value, label);
  };
  const proposalId = requireSafeId(own("proposal_id"), "proposal_id");
  const evalRunId = requireSafeId(own("eval_run_id"), "eval_run_id");
  const holdoutEvalRunId = optionalSafeId(own("holdout_eval_run_id"), "holdout_eval_run_id");
  const agentVersionId = optionalSafeId(own("agent_version_id"), "agent_version_id");
  const deliveryMode = own("delivery_mode");
  if (typeof deliveryMode !== "string" || !EVOLVE_DELIVERY_MODES.has(deliveryMode)) {
    throw new Error(
      'invalid_evolve_provenance: delivery_mode must be "artifact_backed" or "behavior_config_only"',
    );
  }
  return {
    candidate_digest: candidateDigest,
    proposal_id: proposalId,
    eval_run_id: evalRunId,
    ...(holdoutEvalRunId ? { holdout_eval_run_id: holdoutEvalRunId } : {}),
    ...(agentVersionId ? { agent_version_id: agentVersionId } : {}),
    delivery_mode: deliveryMode,
  };
}

/**
 * `mdn-jcs-v1` (RFC 8785) canonical JSON matching `MDN-Apollo/fleet-report.mjs`; the vectors in
 * `contracts/canonical-json/mdn-jcs-v1.json` are shared byte-for-byte with MDN-Apollo and MDN-Foundry.
 */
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
  const rawProvSnake = metadata.evolve_provenance;
  const rawProvCamel = metadata.evolveProvenance;
  if (rawProvSnake !== undefined && rawProvCamel !== undefined) {
    const a = validateEvolveProvenance(rawProvSnake);
    const b = validateEvolveProvenance(rawProvCamel);
    if (canonicalJson(a) !== canonicalJson(b)) {
      throw new Error("invalid_evolve_provenance: conflicting evolve_provenance and evolveProvenance fields");
    }
  }
  const evolveProvenance = validateEvolveProvenance(rawProvSnake ?? rawProvCamel ?? null);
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
    ...(evolveProvenance ? { evolve_provenance: evolveProvenance } : {}),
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
    const st = lstatSync(packDir);
    if (st.isSymbolicLink()) {
      throw new Error(`Refusing symlink pack directory in packs/: ${name}`);
    }
    if (!st.isDirectory()) continue;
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
    const st = lstatSync(absPath);
    if (st.isSymbolicLink()) {
      throw new Error(`Refusing to pack symlink into Apollo release archive: ${relPath}`);
    }
    if (st.isDirectory()) {
      items.push({ relPath: `${relPath}/`, absPath, isDir: true, mode: 0o755 });
      items.push(...walkStageSorted(absPath, relPath));
    } else if (st.isFile()) {
      const isExec = (st.mode & 0o111) !== 0;
      items.push({ relPath, absPath, isDir: false, mode: isExec ? 0o755 : 0o644 });
    } else {
      throw new Error(`Refusing to pack non-regular entry into Apollo release archive: ${relPath}`);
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
    evolveProvenanceFile: process.env.APOLLO_EVOLVE_PROVENANCE_FILE || null,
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
    else if (arg === "--evolve-provenance") opts.evolveProvenanceFile = next();
    else if (arg === "--signed-at") opts.signedAt = next();
    else if (arg === "--help" || arg === "-h") {
      console.log(
        `Usage: node scripts/pack-apollo-release.mjs [--out-dir <dir>] [--version <semver>] [--channel <${RELEASE_CHANNELS.join("|")}>] [--oci-image <repo@sha256:64hex>] [--evolve-provenance <json-file>] [--signing-key <pem-file>] [--verify-public-key <pub-pem>] [--key-id <id>]`,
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
  const rawEvolveProvenance =
    rawOptions.evolveProvenance !== undefined && rawOptions.evolveProvenance !== null
      ? (typeof rawOptions.evolveProvenance === "string"
        ? JSON.parse(rawOptions.evolveProvenance)
        : rawOptions.evolveProvenance)
      : (rawOptions.evolveProvenanceFile
        ? JSON.parse(readFileSync(resolve(rawOptions.evolveProvenanceFile), "utf8"))
        : null);
  const evolveProvenance = validateEvolveProvenance(rawEvolveProvenance);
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
      cpSync(src, dst, { recursive: true, dereference: false, verbatimSymlinks: true });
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
        ...(evolveProvenance ? { evolve_provenance: evolveProvenance } : {}),
      },
      null,
      2,
    ) + "\n",
  );
  if (evolveProvenance) {
    writeFileSync(
      join(agentStage, "release.json"),
      JSON.stringify(
        {
          solution: "mdn-agents",
          solutionVersion: version,
          kind: "agent",
          gitRevision,
          ...(ociImage ? { ociImage } : {}),
          evolve_provenance: evolveProvenance,
        },
        null,
        2,
      ) + "\n",
    );
  }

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
      cpSync(src, join(packsStage, relPath), { recursive: true, dereference: false, verbatimSymlinks: true });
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
        ...(evolveProvenance ? { evolve_provenance: evolveProvenance } : {}),
      },
      null,
      2,
    ) + "\n",
  );
  if (evolveProvenance) {
    writeFileSync(
      join(packsStage, "release.json"),
      JSON.stringify(
        {
          solution: "mdn-agents-packs",
          solutionVersion: version,
          kind: "agent-pack",
          gitRevision,
          evolve_provenance: evolveProvenance,
        },
        null,
        2,
      ) + "\n",
    );
  }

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
    ...(evolveProvenance ? { evolve_provenance: evolveProvenance } : {}),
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
    ...(evolveProvenance ? { evolve_provenance: evolveProvenance } : {}),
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
    ...(meta.evolve_provenance ? { evolve_provenance: meta.evolve_provenance } : {}),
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
      ...(meta.evolve_provenance ? { evolve_provenance: meta.evolve_provenance } : {}),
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
