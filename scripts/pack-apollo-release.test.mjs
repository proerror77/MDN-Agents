import assert from "node:assert/strict";
import { execFileSync, spawnSync } from "node:child_process";
import { createHash, generateKeyPairSync, randomUUID } from "node:crypto";
import { mkdirSync, mkdtempSync, readFileSync, rmSync, symlinkSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { test } from "node:test";
import { fileURLToPath, pathToFileURL } from "node:url";
import {
  buildReleaseEnvelope,
  canonicalJson,
  packApolloRelease,
  validateEvolveProvenance,
  verifyReleaseEnvelope,
} from "./pack-apollo-release.mjs";

if (process.env.CI === "true" && !process.env.MDN_APOLLO_DIR) {
  throw new Error("CI requires MDN_APOLLO_DIR for real loopback Hub registration tests");
}

const script = fileURLToPath(new URL("./pack-apollo-release.mjs", import.meta.url));

test("canonicalJson conforms to the shared mdn-jcs-v1 vectors", () => {
  const vectors = JSON.parse(
    readFileSync(new URL("../contracts/canonical-json/mdn-jcs-v1.json", import.meta.url), "utf8"),
  );
  assert.equal(vectors.contract, "mdn-jcs-v1");
  assert.ok(vectors.cases.length >= 20, `vector file lost cases: ${vectors.cases.length}`);
  for (const vector of vectors.cases) {
    const canonical = canonicalJson(JSON.parse(vector.input));
    assert.equal(canonical, vector.canonical, vector.name);
    assert.equal(createHash("sha256").update(canonical, "utf8").digest("hex"), vector.sha256, vector.name);
  }
});
const image = `example.invalid/mdn-agents@sha256:${"ab".repeat(32)}`;

function fixture(t) {
  const root = mkdtempSync(join(tmpdir(), "mdn-agents-apollo-"));
  t.after(() => rmSync(root, { recursive: true, force: true }));
  writeFileSync(join(root, "README.md"), "Synthetic Agents release\n");
  mkdirSync(join(root, "packs", "example"), { recursive: true });
  writeFileSync(join(root, "packs", "example", "package.yaml"), "id: example\n");
  return root;
}

test("invalid CLI and environment channels preserve the previous catalog", (t) => {
  const root = fixture(t);
  const out = join(root, "out");
  mkdirSync(out);
  const catalog = join(out, "release-catalog.json");
  writeFileSync(catalog, "previous catalog\n");
  for (const args of [["--channel", "canary"], ["--channel", "stable"], ["--channel", ""], []]) {
    const result = spawnSync(process.execPath, [script, "--out-dir", out, "--version", "1.2.3", ...args], {
      cwd: root, env: { APOLLO_RELEASE_CHANNEL: "unsupported" }, encoding: "utf8",
    });
    assert.equal(result.status, 1);
    assert.match(result.stderr, /Invalid Apollo release channel/);
    assert.equal(readFileSync(catalog, "utf8"), "previous catalog\n");
  }
  assert.throws(() => buildReleaseEnvelope({ archiveDigest: "a".repeat(64), channel: "stable" }), /channel/);
});

// The gate drops its per-run database. Standalone CI uses a disposable service.
// Give every registration a fresh catalog, including repeated channel tests.
function packerStorage() {
  const databaseUrl = process.env.MDN_PACKER_POSTGRES_URL;
  assert.ok(databaseUrl, "MDN_PACKER_POSTGRES_URL must name a disposable PostgreSQL database");
  const pg = new URL(databaseUrl);
  if (pg.protocol !== "postgres:" || !["127.0.0.1", "localhost"].includes(pg.hostname)
      || pg.password !== "synthetic-only" || pg.search || !/^\/mdn_apollo_gate(?:_[a-f0-9]+)?$/.test(pg.pathname)) {
    throw new Error("Packer Hub tests require a loopback mdn_apollo_gate database with synthetic-only credentials");
  }
  return { databaseUrl, pgSchema: "packer_" + randomUUID().replaceAll("-", "") };
}

async function verifyHubRegistration(outDir, catalog, channel, publicKey) {
  const hubModule = pathToFileURL(resolve(process.env.MDN_APOLLO_DIR, "hub.mjs"));
  const { createApolloHubServer } = await import(hubModule.href);
  const token = randomUUID();
  const artifacts = join(outDir, "hub-artifacts");
  mkdirSync(artifacts);
  const hub = createApolloHubServer({
    ...packerStorage(),
    artifactDir: artifacts,
    artifactRedirectBaseUrl: null,
    operatorToken: token,
    publisherPublicKeys: publicKey,
    requireSignature: true,
  });
  try {
    const { port } = await hub.start(0, "127.0.0.1");
    assert.equal(hub.storageBackend, "postgresql", "packer Hub storage");
    const base = `http://127.0.0.1:${port}`;
    const headers = { authorization: `Bearer ${token}` };
    for (const release of catalog.releases) {
      const put = await fetch(base + release.artifactUploadPath, {
        method: "PUT", headers, body: readFileSync(join(outDir, release.archiveFile)),
      });
      assert.ok(put.ok, await put.text());
      const registered = await fetch(base + "/api/v1/releases", {
        method: "POST",
        headers: { ...headers, "content-type": "application/json" },
        body: JSON.stringify(release.hubRegistration),
      });
      assert.equal(registered.status, 201, await registered.text());
    }
    const readback = await fetch(base + "/api/v1/releases?channel=" + channel, { headers });
    assert.equal(readback.status, 200);
    const rows = await readback.json();
    assert.equal(rows.length, 2);
    for (const release of catalog.releases) {
      const row = rows.find((item) => item.solution === release.solution);
      assert.ok(row?.signed);
      assert.equal(row.archiveDigest, release.archiveDigest);
      assert.equal(row.channel, channel);
      assert.deepEqual(row.signature, release.signatureEnvelope);
    }
  } finally {
    await hub.close();
  }
}

test("each Hub channel is bound to the signed Agents and Pack archives", async (t) => {
  const root = fixture(t);
  const { privateKey, publicKey } = generateKeyPairSync("ed25519", {
    privateKeyEncoding: { type: "pkcs8", format: "pem" },
    publicKeyEncoding: { type: "spki", format: "pem" },
  });
  for (const [index, channel] of ["dev", "rc", "release"].entries()) {
    await t.test(channel, async (ct) => {
      const version = `1.2.${index}`;
      const outDir = join(root, channel);
      // Omit the programmatic channel on dev to exercise the default.
      await packApolloRelease({
        repoRoot: root, outDir, version, channel: index ? channel : undefined,
        ociImage: image, signingKeyPem: privateKey,
      });
      const catalog = JSON.parse(readFileSync(join(outDir, "release-catalog.json"), "utf8"));
      assert.equal(catalog.releases.length, 2);
      for (const [i, release] of catalog.releases.entries()) {
        const { hubRegistration: record, signatureEnvelope } = release;
        const expected = i === 0
          ? { solution: "mdn-agents", kind: "agent", dependencies: {}, compatibility: null }
          : { solution: "mdn-agents-packs", kind: "agent-pack", dependencies: { "mdn-agents": `^${version}` }, compatibility: { agents: ">=1.2.0" } };
        for (const [field, value] of Object.entries({ ...expected, channel, solutionVersion: version, migration: { mode: "online", reversible: true } })) {
          assert.deepEqual(record[field], value);
          assert.deepEqual(signatureEnvelope[field], value);
        }
        assert.equal(record.ociImage, i === 0 ? image : undefined);
        assert.equal(signatureEnvelope.ociImage, record.ociImage);
        assert.deepEqual(record.signatureEnvelope, signatureEnvelope);
        const archive = readFileSync(join(outDir, release.archiveFile));
        const digest = createHash("sha256").update(archive).digest("hex");
        assert.equal(record.archiveDigest, digest);
        assert.equal(signatureEnvelope.archiveDigest, digest);
        assert.equal(verifyReleaseEnvelope(signatureEnvelope, publicKey).valid, true);
      }
      await ct.test("register and read back on the real loopback Hub", {
        skip: process.env.MDN_APOLLO_DIR ? false : "Set MDN_APOLLO_DIR to an Apollo checkout for cross-repo registration.",
      }, async () => {
        await verifyHubRegistration(outDir, catalog, channel, publicKey);
      });
    });
  }
});

test("explicit foundryCompat binds compatibility.foundry on the agent artifact", async (t) => {
  const root = fixture(t);
  const outDir = join(root, "colocated");
  await packApolloRelease({
    repoRoot: root,
    outDir,
    version: "0.3.0",
    channel: "release",
    foundryCompat: ">=0.19.0",
  });
  const catalog = JSON.parse(readFileSync(join(outDir, "release-catalog.json"), "utf8"));
  const agent = catalog.releases.find((r) => r.solution === "mdn-agents");
  assert.deepEqual(agent.compatibility, { foundry: ">=0.19.0" });
  assert.deepEqual(agent.hubRegistration.compatibility, { foundry: ">=0.19.0" });
  assert.deepEqual(agent.signatureEnvelope.compatibility, { foundry: ">=0.19.0" });
});

test("evolve_provenance enforces strict 6-key snake_case allowlist and embeds deterministic release.json + signed envelope", async (t) => {
  const validProvenance = {
    candidate_digest: "c".repeat(64),
    proposal_id: "prop-001",
    eval_run_id: "eval-001",
    holdout_eval_run_id: "holdout-001",
    agent_version_id: "ver-001",
    delivery_mode: "artifact_backed",
  };
  assert.deepEqual(validateEvolveProvenance(validProvenance), validProvenance);
  // Omit optional null/empty fields cleanly.
  assert.deepEqual(
    validateEvolveProvenance({
      candidate_digest: "d".repeat(64),
      proposal_id: "prop-002",
      eval_run_id: "eval-002",
      holdout_eval_run_id: null,
      agent_version_id: "",
      delivery_mode: "behavior_config_only",
    }),
    {
      candidate_digest: "d".repeat(64),
      proposal_id: "prop-002",
      eval_run_id: "eval-002",
      delivery_mode: "behavior_config_only",
    },
  );
  // Reject unknown keys, sha256:-prefixed candidate_digest, and invalid delivery_mode.
  assert.throws(
    () => validateEvolveProvenance({ ...validProvenance, extra_key: "nope" }),
    /invalid_evolve_provenance/,
  );
  assert.throws(
    () => validateEvolveProvenance({ ...validProvenance, candidate_digest: `sha256:${"c".repeat(64)}` }),
    /invalid_evolve_provenance/,
  );
  assert.throws(
    () => validateEvolveProvenance({ ...validProvenance, delivery_mode: "unsupported" }),
    /invalid_evolve_provenance/,
  );

  const root = fixture(t);
  const { privateKey, publicKey } = generateKeyPairSync("ed25519", {
    privateKeyEncoding: { type: "pkcs8", format: "pem" },
    publicKeyEncoding: { type: "spki", format: "pem" },
  });
  const provFile = join(root, "evolve-provenance.json");
  writeFileSync(provFile, JSON.stringify(validProvenance, null, 2));
  const keyFile = join(root, "publisher.pem");
  writeFileSync(keyFile, privateKey, { mode: 0o600 });

  const outCli = join(root, "out-cli");
  const outApi = join(root, "out-api");
  const fixedSignedAt = "2026-12-09T00:00:00.000Z";
  const cliRun = spawnSync(
    process.execPath,
    [
      script,
      "--out-dir",
      outCli,
      "--version",
      "1.9.0",
      "--channel",
      "release",
      "--evolve-provenance",
      provFile,
      "--signing-key",
      keyFile,
      "--signed-at",
      fixedSignedAt,
    ],
    { cwd: root, encoding: "utf8" },
  );
  assert.equal(cliRun.status, 0, cliRun.stderr);

  const apiCatalog = await packApolloRelease({
    repoRoot: root,
    outDir: outApi,
    version: "1.9.0",
    channel: "release",
    evolveProvenance: validProvenance,
    signingKeyPem: privateKey,
    signedAt: fixedSignedAt,
  });
  const cliCatalog = JSON.parse(readFileSync(join(outCli, "release-catalog.json"), "utf8"));

  // Deterministic tar.gz + envelope match across CLI and programmatic packing.
  assert.equal(cliCatalog.releases[0].archiveDigest, apiCatalog.releases[0].archiveDigest);
  assert.equal(cliCatalog.releases[1].archiveDigest, apiCatalog.releases[1].archiveDigest);

  for (const rel of apiCatalog.releases) {
    assert.deepEqual(rel.evolve_provenance, validProvenance);
    assert.deepEqual(rel.hubRegistration.evolve_provenance, validProvenance);
    assert.deepEqual(rel.signatureEnvelope.evolve_provenance, validProvenance);
    assert.equal(verifyReleaseEnvelope(rel.signatureEnvelope, publicKey).valid, true);

    const tarPath = join(outApi, rel.archiveFile);
    const tarEntries = execFileSync("tar", ["-tzf", tarPath], { encoding: "utf8" })
      .split(/\r?\n/)
      .filter(Boolean);
    assert.ok(tarEntries.includes("release.json"), `Expected release.json in ${rel.solution} tar.gz`);
    const innerReleaseJson = JSON.parse(
      execFileSync("tar", ["-xzOf", tarPath, "release.json"], { encoding: "utf8" }),
    );
    assert.deepEqual(innerReleaseJson.evolve_provenance, validProvenance);
  }

  await t.test(
    "register signed evolve_provenance release on real loopback Apollo Hub (PUT before POST)",
    {
      skip: process.env.MDN_APOLLO_DIR
        ? false
        : "Set MDN_APOLLO_DIR to an Apollo checkout for cross-repo registration.",
    },
    async () => {
      const hubModule = pathToFileURL(resolve(process.env.MDN_APOLLO_DIR, "hub.mjs"));
      const { createApolloHubServer } = await import(hubModule.href);
      const token = randomUUID();
      const artifacts = join(outApi, "hub-artifacts-evolve");
      mkdirSync(artifacts, { recursive: true });
      const hub = createApolloHubServer({
        ...packerStorage(),
        artifactDir: artifacts,
        artifactRedirectBaseUrl: null,
        operatorToken: token,
        publisherPublicKeys: publicKey,
        requireSignature: true,
      });
      try {
        const { port } = await hub.start(0, "127.0.0.1");
        assert.equal(hub.storageBackend, "postgresql", "packer Hub storage");
        const base = `http://127.0.0.1:${port}`;
        const headers = { authorization: `Bearer ${token}` };
        for (const release of apiCatalog.releases) {
          // Upload artifact BEFORE POST /api/v1/releases (Apollo PR #14 wrapped-archive invariant).
          const put = await fetch(base + release.artifactUploadPath, {
            method: "PUT",
            headers,
            body: readFileSync(join(outApi, release.archiveFile)),
          });
          assert.ok(put.ok, await put.text());
          const reg = await fetch(base + "/api/v1/releases", {
            method: "POST",
            headers: { ...headers, "content-type": "application/json" },
            body: JSON.stringify(release.hubRegistration),
          });
          assert.equal(reg.status, 201, await reg.text());
        }
        const readback = await fetch(
          `${base}/api/v1/releases?candidate_digest=${validProvenance.candidate_digest}`,
          { headers },
        );
        assert.equal(readback.status, 200);
        const rows = await readback.json();
        assert.equal(rows.length, 2);
        for (const release of apiCatalog.releases) {
          const row = rows.find((item) => item.solution === release.solution);
          assert.ok(row?.signed);
          assert.deepEqual(row.evolve_provenance, validProvenance);
          assert.deepEqual(row.signature.evolve_provenance, validProvenance);
        }
      } finally {
        await hub.close();
      }
    },
  );

  await t.test("P2-5: rejects prototype-inherited provenance and symlinks in staged directories", async () => {
    const inherited = Object.create(validProvenance);
    assert.throws(
      () => validateEvolveProvenance(inherited),
      /invalid_evolve_provenance/,
      "prototype-inherited evolve_provenance fields must be rejected via Object.hasOwn",
    );

    const symRoot = fixture(t);
    const secretFile = join(symRoot, "outside-secret.txt");
    writeFileSync(secretFile, "DO-NOT-PACK-SECRET\n");
    symlinkSync(secretFile, join(symRoot, "packs", "example", "linked-secret.txt"));
    await assert.rejects(
      () =>
        packApolloRelease({
          repoRoot: symRoot,
          outDir: join(symRoot, "out-sym"),
          version: "0.9.1",
          channel: "dev",
          ociImage: image,
          signedAt: "2026-04-12T00:00:00.000Z",
        }),
      /Refusing to pack symlink/,
      "packer must reject symlinks fail-closed instead of dereferencing them",
    );
  });
});
