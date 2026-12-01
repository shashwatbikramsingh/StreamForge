# StreamForge — CI/CD & Branch Protection Specification

**Workflows:** `.github/workflows/ci.yml`, `.github/workflows/deploy-pages.yml`  
**Baseline:** Day 12 Milestone 3

---

## 1. CI Pipeline Architecture (`.github/workflows/ci.yml`)

Every `push` to `main` and `pull_request` targeting `main` executes five independent jobs with top-level least-privilege `permissions: contents: read`:

| Job ID | Required GitHub Status Check Name | Scope |
| :--- | :--- | :--- |
| `backend-unit` | `Backend Unit Tests (Python 3.13)` | Python 3.13, `pip install ".[dev]"`, canonical API/consumer/producer entrypoint verification, hermetic `pytest` suite + JUnit assertion (`skipped == 0`, `tests >= 380`) |
| `backend-integration` | `Backend Integration Tests (PostgreSQL 16 + Kafka KRaft)` | Boots `postgres` + `kafka` via Docker Compose, verifies DB/Kafka readiness, executes live storage/producer/pipeline/chaos/API integration suite + JUnit assertion (`skipped == 0`, `tests >= 50`) |
| `frontend` | `Frontend CI (Node 22.14, Oxlint, TypeScript, Vite)` | Node `22.14` (`@rolldown/binding-linux-x64-musl` / Vite 8 compatible), `npm ci`, `npm run lint` (`oxlint`), `npm run build` (`tsc -b && vite build`) |
| `docker` | `Docker CI (Builds, Compose Validation & Live Stack Smoke)` | Validates `docker-compose.yml` & `docker-compose.prod.yml`, builds all 4 custom images, verifies non-root UIDs (`10001` Python, `101` Nginx) + entrypoints, boots full stack, runs `test_canonical_docker_api_live.py` (`skipped == 0`, `tests == 3`) |
| `security` | `Security CI (Dependency & Secret Scanning)` | Runs `pip-audit`, `npm audit --audit-level=high`, Gitleaks (`v8.24.2` with narrow `.gitleaks.toml`), and `actionlint` (`v1.7.12`) |

### Supply-Chain Controls
- All third-party GitHub Actions in both `.github/workflows/ci.yml` and `.github/workflows/deploy-pages.yml` are pinned to verified 40-character commit SHAs with inline version comments.
- Concurrency cancels superseded PR runs (`cancel-in-progress: ${{ github.event_name == 'pull_request' }}`) without interrupting `main` push runs.
- `.gitleaks.toml` keeps default rules active across `src/`, `tests/`, `.env.example`, and `docker/` with `condition = "AND"` scoping only the two synthetic UI showcase string values (`idem_8f99a0b1`, `imei_86194205`) in `landing/src/components/UseCasesAndReliability.tsx`.

---

## 2. Required GitHub Branch Protection / Ruleset Configuration for `main`

Because pull-request workflows are informational until enforced by repository settings, configure a **Branch Protection Rule** (or **Repository Ruleset**) on `main` in **GitHub → Settings → Rules / Branches** with these required controls:

1. **Protect matching branches:** `main`
2. **Require a pull request before merging:** Enabled
   - Require approvals: at least **1** (recommended for team workflows; or require code-owner / status-check review).
   - Dismiss stale pull request approvals when new commits are pushed: **Enabled**.
   - Require conversation resolution before merging: **Enabled**.
3. **Require status checks to pass before merging:** **Enabled**
   - Require branches to be up to date before merging (**Strict mode**): **Enabled**.
   - **Mandatory status checks (all 5 must pass):**
     - `Backend Unit Tests (Python 3.13)`
     - `Backend Integration Tests (PostgreSQL 16 + Kafka KRaft)`
     - `Frontend CI (Node 22.14, Oxlint, TypeScript, Vite)`
     - `Docker CI (Builds, Compose Validation & Live Stack Smoke)`
     - `Security CI (Dependency & Secret Scanning)`
4. **History & Safety Restrictions:**
   - **Do not allow bypassing the above settings** (enforce on administrators where appropriate).
   - **Block force pushes:** Enabled.
   - **Restrict deletions:** Enabled.
5. **Actions Token Permissions (Repository Settings → Actions → General):**
   - Set **Workflow permissions** to **Read repository contents and packages permission** (least-privilege default).

### Reproducible GitHub CLI Verification / Application Example

Once `.github/workflows/ci.yml` has run on `main`, the mandatory checks can be configured or audited via GitHub CLI (`gh`):

```bash
gh api \
  --method PUT \
  -H "Accept: application/vnd.github+json" \
  /repos/shashwatbikramsingh/StreamForge/branches/main/protection \
  --input - <<'EOF'
{
  "required_status_checks": {
    "strict": true,
    "contexts": [
      "Backend Unit Tests (Python 3.13)",
      "Backend Integration Tests (PostgreSQL 16 + Kafka KRaft)",
      "Frontend CI (Node 22.14, Oxlint, TypeScript, Vite)",
      "Docker CI (Builds, Compose Validation & Live Stack Smoke)",
      "Security CI (Dependency & Secret Scanning)"
    ]
  },
  "enforce_admins": true,
  "required_pull_request_reviews": {
    "dismiss_stale_reviews": true,
    "required_approving_review_count": 1
  },
  "restrictions": null,
  "required_conversation_resolution": true,
  "allow_force_pushes": false,
  "allow_deletions": false
}
EOF
```
