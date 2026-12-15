# Dashboard design

Direction approved: a larger redesign of the prediction monitor.

- Product: fraud prediction monitoring for transaction review
- Character: calm, precise, technical
- World: an operational monitoring console
- Moments: the flagged count and transaction probability scores
- Signature: a static status dot next to the inference mode

The original screen had overlapping table headers and rows in the supplied
screenshots, faint metadata, widely tracked uppercase labeling, heavy headings,
and three separate equal-sized metric cards. The redesign preserves section
order, Vietnamese content, filters, totals, streaming latency when available,
UTC timestamps, native table controls, and database recovery behavior.

## Passes

1. Spacing: 4px rhythm, 24px panel padding, 40px table rows, with room allocated
   for the header and eight alert rows or six recent rows.
2. Color: neutral surfaces, three text roles, existing teal for probability
   bars and connection status, amber for the suspected-fraud count and scores.
3. Icons: a plain Random Forest wordmark replaces the large shield decoration.
4. Copy: sentence-case model identification and a specific Vietnamese subtitle;
   no added claims, features, or sample data.
5. Type: 500-weight headings and figures, tabular numerals, quieter metadata.
6. Layout: a wider workspace with a masthead, a dedicated filter panel, and a
   single summary strip with an asymmetric first column. Filters and metrics
   stack on narrow screens; tables retain horizontal scrolling.
7. Details: numbered section headings, quiet dividers, control focus outlines,
   stable table keys, and consistent radii. Streamlit owns canvas table rendering.
8. Visuals: the actual transaction data carries the visual emphasis. No images
   were generated and no image prompts were needed.
9. Motion: no decorative animation; the existing refresh interval is retained.

## Validation

All three existing prediction-sync integration tests passed in the predictions
container using temporary PostgreSQL tables. These include dashboard filter
changes, database outage recovery, refreshed counts, and streaming latency.
Desktop and narrow browser checks found two rendered tables and no UI exceptions
or page-level horizontal overflow. Screenshots are saved locally under
`artifacts/dashboard/desktop.png` and `artifacts/dashboard/mobile.png`.

Design process guided by [unslop](https://heydamir.design/unslop), created by
Damir Sokolovsky ([@heydamir](https://x.com/heydamir)), licensed CC BY 4.0.
