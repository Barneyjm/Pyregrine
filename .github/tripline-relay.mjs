// tripline relay for GitHub: one file, no dependencies, runs in your own GitHub Actions.
//
// SPDX-License-Identifier: LicenseRef-PolyForm-Shield-1.0.0
// Licensed under the PolyForm Shield License 1.0.0: https://polyformproject.org/licenses/shield/1.0.0
// Use, change and share it freely, except to make a product that competes with tripline.
// Required Notice: Copyright Decision Circuits (https://decisioncircuits.com)
//
// Instead of installing the tripline GitHub App, you run this. GitHub's full event stays in your Actions run. This file
// keeps only the fields listed in reduce() below (who, what, where, when, and the names of changed files) and sends
// that to tripline. Nothing else leaves: no code, diffs, titles, descriptions, comments or commit messages. The log of
// each run prints exactly what was sent.
//
// Setup:
//   1. Save this file in your repository as .github/tripline-relay.mjs
//   2. Add a repository (or organisation) secret TRIPLINE_KEY: a site key from the tripline portal.
//   3. Add two workflows. The first does nothing; it only marks that a pull request changed:
//
//      # .github/workflows/tripline-pr.yml
//      name: tripline-pr
//      on: { pull_request: { types: [opened, synchronize, reopened, closed] } }
//      permissions: {}
//      jobs: { mark: { runs-on: ubuntu-latest, steps: [ { run: "true" } ] } }
//
//      # .github/workflows/tripline.yml
//      name: tripline
//      on:
//        workflow_run: { workflows: [tripline-pr], types: [completed] }
//        push:
//        create:
//        delete:
//        release: { types: [published] }
//      permissions: { contents: read, pull-requests: read, checks: write }
//      jobs:
//        tripline:
//          runs-on: ubuntu-latest
//          steps:
//            - uses: actions/checkout@v5
//              with: { sparse-checkout: .github/tripline-relay.mjs, sparse-checkout-cone-mode: false }
//            - run: node .github/tripline-relay.mjs
//              env: { TRIPLINE_KEY: "${{ secrets.TRIPLINE_KEY }}", GITHUB_TOKEN: "${{ github.token }}" }
//
// The second workflow always runs from your default branch, never from a pull request, so a contributor cannot change
// what it sends, and it never checks out or runs a pull request's code. It looks each pull request up through GitHub's
// API and posts a check named "tripline" on it: red when tripline says not to check the branch out in a trusted
// workspace. Make that check required to block merging. (GitHub holds the first workflow for a first-time contributor
// from a fork until a maintainer approves it; it runs nothing, so approving it is safe.)

const env = typeof process === "undefined" ? {} : process.env;
const HOST = env.TRIPLINE_HOST || "https://tripline.decisioncircuits.com";

/** The only fields sent. tripline reads nothing else from a GitHub event (its tests check this file against its own parser). */
export function reduce(event, p) {
	const pick = (o, keys) => (o && typeof o === "object" ? Object.fromEntries(keys.filter((k) => o[k] !== undefined).map((k) => [k, o[k]])) : undefined);
	const out = {
		sender: pick(p.sender, ["login"]),
		repository: pick(p.repository, ["full_name", "default_branch", "private"]),
		...pick(p, ["action", "ref", "ref_type", "created", "deleted", "forced", "before", "after"]),
	};
	if (event === "push") out.commits = (p.commits ?? []).map((c) => pick(c, ["added", "modified", "removed"]));
	if (p.pull_request) {
		const pr = p.pull_request;
		out.pull_request = { ...pick(pr, ["number", "merged", "created_at", "closed_at", "author_association"]), head: pick(pr.head, ["ref", "sha"]), user: pick(pr.user, ["login"]) };
	}
	if (p.workflow_run) out.workflow_run = pick(p.workflow_run, ["event", "head_branch"]);
	return out;
}

async function gh(path, init) {
	const r = await fetch(`https://api.github.com${path}`, { ...init, headers: { authorization: `Bearer ${env.GITHUB_TOKEN}`, accept: "application/vnd.github+json", "x-github-api-version": "2022-11-28", ...(init?.body ? { "content-type": "application/json" } : {}) } });
	if (!r.ok) throw new Error(`GitHub ${r.status} for ${path.split("?")[0]}`);
	return r.json();
}
const names = (files) => (files ?? []).slice(0, 300).map((f) => ({ name: String(f.filename), status: String(f.status) }));
const SHA = /^[0-9a-f]{40}$/;
const repoPath = (full) => full.split("/").map(encodeURIComponent).join("/");

async function tripline(path, body) {
	const r = await fetch(`${HOST}${path}`, { method: "POST", headers: { authorization: `Bearer ${env.TRIPLINE_KEY}`, "content-type": "application/json", "user-agent": "tripline-relay/2" }, body: JSON.stringify(body), signal: AbortSignal.timeout(15000) });
	const out = await r.json().catch(() => ({}));
	if (!r.ok) throw new Error(`tripline ${r.status}: ${out.detail ?? out.error ?? ""}`);
	return out;
}
async function send(body) {
	console.log("Sent to tripline:\n" + JSON.stringify(body, null, 2));
	return tripline("/v1/github/relay", body);
}
async function prFiles(repo, n) {
	const out = [];
	for (let page = 1; page <= 3; page++) {
		const got = await gh(`/repos/${repo}/pulls/${n}/files?per_page=100&page=${page}`);
		out.push(...names(got));
		if (got.length < 100) break;
	}
	return out;
}

/** A pull request, from the workflow_run that marked it: looked up through GitHub's API, compared with the last head
 * tripline saw, sent, and given a "tripline" check on its head commit. */
async function pullRequest(run, repoFull) {
	const repo = repoPath(repoFull);
	let n = run.pull_requests?.[0]?.number;
	if (!n) {
		// From a fork, GitHub leaves pull_requests empty: find it by its head branch.
		const owner = run.head_repository?.owner?.login;
		const found = owner ? await gh(`/repos/${repo}/pulls?state=all&head=${encodeURIComponent(`${owner}:${run.head_branch}`)}&per_page=5`) : [];
		n = (found.find((p) => p.head?.sha === run.head_sha) ?? found[0])?.number;
	}
	if (!n) return console.log("No pull request found for this run.");
	const pr = await gh(`/repos/${repo}/pulls/${n}`);
	const base = { repository: { full_name: repoFull, default_branch: pr.base?.repo?.default_branch, private: pr.base?.repo?.private }, sender: { login: run.triggering_actor?.login ?? run.actor?.login ?? pr.user?.login }, pull_request: pr };
	if (pr.state === "closed") return send({ event: "pull_request", payload: reduce("pull_request", { ...base, action: "closed" }) });
	const head = pr.head.sha;
	const { before } = await tripline("/v1/github/relay/seen", { repo: repoFull, number: n, head });
	const all = await prFiles(repo, n);
	let body;
	if (before && before !== head && SHA.test(before)) {
		let files = all, forced = false;
		try {
			const c = await gh(`/repos/${repo}/compare/${before}...${head}`);
			files = names(c.files);
			forced = c.status === "diverged" || c.status === "behind";
		} catch (e) {
			console.log(`::warning::could not compare with the last head: ${e.message}`);
		}
		body = { event: "pull_request", payload: reduce("pull_request", { ...base, action: "synchronize", before, after: head }), files, forced, prFiles: all };
	} else body = { event: "pull_request", payload: reduce("pull_request", { ...base, action: before ? "reopened" : "opened" }), files: all, forced: false };
	const out = await send(body);
	const c = out.check;
	if (!c) return;
	await gh(`/repos/${repo}/check-runs`, { method: "POST", body: JSON.stringify({ name: "tripline", head_sha: head, status: "completed", conclusion: c.conclusion, details_url: `${HOST}/open-source/review`, output: { title: c.title.slice(0, 250), summary: c.summary.slice(0, 60000) } }) });
	console.log(`Check on #${n}: ${c.conclusion}: ${c.title}`);
}

/** Changed file names on a pushed branch (never contents) and whether history was rewritten. Actions' push events carry
 * no file lists, so they come from GitHub's API with this run's own token. */
async function pushChanges(p) {
	// Like the App: the default branch only when history was rewritten (a merge there is not a contributor's push).
	if (!p.forced && p.ref === `refs/heads/${p.repository?.default_branch}`) return null;
	if (p.deleted || !String(p.ref).startsWith("refs/heads/") || !SHA.test(p.before ?? "") || !SHA.test(p.after ?? "") || /^0+$/.test(p.before)) return null;
	try {
		const c = await gh(`/repos/${repoPath(p.repository.full_name)}/compare/${p.before}...${p.after}`);
		return { files: names(c.files), forced: c.status === "diverged" || c.status === "behind" };
	} catch (e) {
		console.log(`::warning::could not list changed files: ${e.message}`);
		return null;
	}
}

async function main() {
	const fs = await import("node:fs");
	const raw = JSON.parse(fs.readFileSync(env.GITHUB_EVENT_PATH, "utf8"));
	const event = env.GITHUB_EVENT_NAME;
	if (!env.TRIPLINE_KEY) throw new Error("set the TRIPLINE_KEY secret");
	if (event === "workflow_run") {
		if (raw.workflow_run?.event !== "pull_request") return;
		return pullRequest(raw.workflow_run, raw.repository.full_name);
	}
	const extra = event === "push" ? await pushChanges(raw) : null;
	const out = await send({ event, payload: reduce(event, raw), ...(extra ?? {}) });
	console.log(`tripline accepted ${out.accepted ?? 0} record(s).`);
}

if (env.GITHUB_ACTIONS) main().catch((e) => {
	// tripline or GitHub being unreachable never fails your build.
	console.log(`::warning::tripline relay: ${e.message}`);
});
