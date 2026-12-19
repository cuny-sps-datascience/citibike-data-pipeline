# DATA 622 final project documentation

This folder contains the four documentation items required by the [DATA 622 project brief](https://georgehagstrom.github.io/DATA622Fall2026/assignments/project.html):

1. [Model card](model_card.md)
2. [Dataset datasheet](datasheet.md)
3. [Production runbook](runbook.md)
4. [Whitepaper / technical blog post](whitepaper.qmd), targeting approximately 2,000 words

The documents describe the delivered 31-station next-hour departure forecast and distinguish measured model results from uncompleted production-monitoring requirements. They are based on the pinned December 3 model manifest and the latest available class-workspace execution notes dated December 17, 2026.

Render the whitepaper to PDF or HTML with Quarto:

```sh
quarto render whitepaper.qmd
```

The attached PDF is also reproducible with Pandoc and XeLaTeX:

```sh
pandoc whitepaper.qmd --from markdown --output whitepaper.pdf --pdf-engine=xelatex \
  --toc --number-sections -V geometry:margin=1in -V fontsize=11pt
```

## Evidence and open deliverables

- September temporal evaluation: 20,819 station-hours; LightGBM weather MAE 2.111 departures/hour, compared with 2.139 for the historical station/weekday/hour baseline. RMSE was effectively tied (3.395 vs. 3.393).
- One class-workspace Run Now check wrote all 31 forecast rows for one target hour. This verified the job path and bundle readback, but it was not a scheduled production run.
- The hourly job was paused in the latest verified record. The course's four-week production-monitoring requirement is therefore not evidenced as complete.
- The October training refresh did not complete in the last available run record. The Team 6 reporting setup is documented in the job bundle, but no successful class-workspace run of it is present in the evidence used here.
- The requirement to publish an additional documented dataset in the shared class catalog and verify access for another team remains unconfirmed. The forecast output table is not counted as proof of that requirement.
