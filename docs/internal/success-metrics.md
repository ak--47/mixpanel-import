# Success metrics

## What this service measures

The web UI (`ui/`) sends events to Mixpanel. The CLI and the library send nothing.
A web UI opened from an origin that contains `local` opts out.
The setup is in `ui/public/analytics.js`.

| Metric | Event | Property |
|---|---|---|
| Active users, and who they are | `$mp_web_page_view`, `$mp_click`, `$mp_dead_click`, `$mp_rage_click`, `$mp_input_change`, `$mp_submit`, `$mp_scroll`, `$mp_page_leave`, `import started`, `import completed`, `import failed` | `distinct_id` |
| Last use | the same events | `time` |
| Page views | `$mp_web_page_view` | `current_url_path` |
| Imports started | `import started` | `record_type`, `file_source` |

Rules for readers:

- Count a `distinct_id` that starts with `$device:` as anonymous, not as a person.
- `$mp_session_record` and `$opt_in` do not show use. Do not count them.
- Leave out test traffic, and pages that another host serves.
- No metric here reports health.
