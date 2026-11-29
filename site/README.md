# Landing page

The Kian landing page: plain HTML, CSS and JavaScript. No build step, no external requests, no
cookies, no client-side framework.

## Preview

```bash
python3 -m http.server 8080 --directory site
```

Open <http://127.0.0.1:8080>. `_headers` is a Cloudflare Pages file, so the local server does not
apply the CSP; that is expected.

## Deploy to Cloudflare Pages

The release workflow (`.github/workflows/release.yml`) publishes this directory on every `v*` tag,
from the tagged commit. It deploys with `--branch main`, the project's production branch, and it
checks the tag against `index.html` first: a tag whose page still declares another
`softwareVersion` fails before the build starts. Only the newest `v*` tag deploys, so re-running an
older release does not overwrite a newer page.

One-time setup:

- Create a Cloudflare API token with **Account → Cloudflare Pages → Edit** and save it as the
  `CLOUDFLARE_API_TOKEN` repository secret.
- Save the account id as the `CLOUDFLARE_ACCOUNT_ID` repository variable.

A manual upload is still useful for a preview or an emergency, and takes the same path:

```bash
npx wrangler pages deploy site --project-name kian-site --branch main
```

Without `--branch main` the upload becomes a preview deployment instead of production.

Do not connect the repository in the Cloudflare dashboard: that deploys on every push and bypasses
the tag and version checks.

Bind a custom domain under **Custom domains** once DNS points at Cloudflare.

## Live

<https://kian-site.pages.dev/> (Cloudflare Pages, project `kian-site`). Every deploy uploads `site/`
as-is; `_headers` supplies the CSP, HSTS and cache policy. There is no GitHub Pages mirror — the
Cloudflare project is the only deployment, published by the release workflow on every `v*` tag.

## Before going live

- Replace `https://kian-site.pages.dev` in `index.html` (canonical plus Open Graph/Twitter URLs)
  with the production origin once a custom domain is bound. The current value matches the default
  `wrangler` project name.
- Replace `flyer103/kian-runtime` if the repository moves.
- Regenerate `assets/og.png` when the headline or one-liner changes.
- Cloudflare Web Analytics is enabled on the Pages project, so the platform injects its beacon into
  the deployed HTML; `_headers` allows exactly that host (`static.cloudflareinsights.com` for the
  script, `cloudflareinsights.com` for the beacon request). Any other third-party script still needs
  the CSP widened first.

## Notes

- The page mirrors the claims in the root `README.md`; when the README's features or quickstart
  change, update `index.html` in the same change. The recorded demo GIF stays in the README rather
  than being duplicated here.
- A release commit bumps `softwareVersion` in `index.html`. The release workflow refuses a tag whose
  page still names another version, so the live page cannot lag the release it documents.
- Repository convention: all text is English.
- Unknown nested paths (`/a/b`) get `404.html`, whose relative assets resolve against the requested
  path; the site is a single page, so this trade-off is accepted.
