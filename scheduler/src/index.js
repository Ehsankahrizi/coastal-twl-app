// Starts the hourly TWL update on GitHub Actions.
//
// GitHub's own schedule for this workflow is unreliable (since 2026-12-03 it
// starts no runs at all), so this Worker's cron trigger calls
// workflow_dispatch every hour. check=true makes the workflow skip everything
// unless NOAA has posted a new cycle, so an extra trigger costs ~12 seconds.
//
// Secret: GITHUB_TOKEN, a fine-grained token limited to this repository with
// "Actions: Read and write" permission. Set it with `wrangler secret put`.

const REPO = "Ehsankahrizi/coastal-twl-app";
const WORKFLOW = "hourly_update.yml";

async function dispatch(env) {
  const res = await fetch(
    `https://api.github.com/repos/${REPO}/actions/workflows/${WORKFLOW}/dispatches`,
    {
      method: "POST",
      headers: {
        Authorization: `Bearer ${env.GITHUB_TOKEN}`,
        Accept: "application/vnd.github+json",
        "X-GitHub-Api-Version": "2022-11-28",
        "User-Agent": "twl-hourly-scheduler",
      },
      body: JSON.stringify({ ref: "main", inputs: { check: "true" } }),
    },
  );
  if (res.status !== 204) {
    // Throwing marks the cron invocation as failed in the Cloudflare dashboard.
    throw new Error(`GitHub answered ${res.status}: ${await res.text()}`);
  }
  console.log("Dispatched the TWL update workflow");
}

export default {
  async scheduled(controller, env, ctx) {
    await dispatch(env);
  },
};
