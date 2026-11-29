name: orderflow-live

on:
  schedule:
    - cron: "0 */6 * * *"
  workflow_dispatch:

concurrency:
  group: orderflow-live
  cancel-in-progress: false

permissions:
  contents: write
  actions: write

jobs:
  run:
    runs-on: ubuntu-latest
    timeout-minutes: 330
    steps:
      - uses: actions/checkout@v4

      - uses: actions/setup-python@v5
        with:
          python-version: "3.11"

      - name: Install deps
        run: pip install aiohttp websockets python-dotenv

      - name: Run bot
        env:
          NTFY_URL: ${{ secrets.NTFY_URL }}
          NTFY_TOKEN: ${{ secrets.NTFY_TOKEN }}
        run: |
          set +e
          timeout -s INT -k 30 300m python run_all.py
          echo "exit=$?"
          exit 0

      - name: Save state
        if: always()
        run: |
          git config user.name bot
          git config user.email bot@users.noreply.github.com
          git add -f alerts_state.json windows_state.json futures_state.json market_flow_state.json || true
          git commit -m "state [skip ci]" || true
          git push || true

      - name: Chain next run
        if: always()
        env:
          GH_TOKEN: ${{ github.token }}
        run: |
          sleep 20
          gh workflow run orderflow-live.yml --ref ${{ github.ref_name }} || true
