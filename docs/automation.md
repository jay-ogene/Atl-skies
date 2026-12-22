# Automation (Step 5)

The pipeline refreshes once a week. The Fabric capacity runs only during that window, so it costs about 1.5 capacity-hours a week.

## Weekly timeline (Monday, Eastern time)

| Time | What happens | Where it lives |
|---|---|---|
| 6:00 | Resume capacity `atlskiesf2` | Azure Logic App `la-atlskies-resume` |
| 6:15 | Run `pl_atl_skies_refresh` (8 notebooks, about 20 min) | Fabric pipeline schedule |
| 7:30 | Pause capacity `atlskiesf2` | Azure Logic App `la-atlskies-pause` |

## Pipeline `pl_atl_skies_refresh`

The steps run in this order, each one starting only if the previous one succeeded:

`bronze_noaa → bronze_bts → silver_weather → silver_flights → gold_star → gold_q1_q2 → gold_q3 → gold_q4`

- The Bronze steps retry once after 5 minutes, to cover temporary download failures.
- Each step times out after 1 hour.
- No base parameters are set, so each notebook uses its own defaults.
- **Failure notifications:** if a scheduled run fails, Fabric emails the Gmail account, which is in the tenant as a B2B guest. Manual runs don't send emails.

## Logic Apps (capacity on and off)

- **Plan:** Consumption, multi-tenant. You pay per action, a fraction of a cent a week. Don't use the Standard plan, which bills by the hour.
- **Sign-in:** each Logic App uses its own system-assigned managed identity, so there are no passwords or keys.
- **Permission:** each identity has the **Contributor** role on the capacity `atlskiesf2` only, not on the resource group or subscription. A stricter option for later is a custom role with only the suspend and resume actions.
- **Trigger:** Recurrence, weekly on Monday, time zone Eastern. **Start time is set** so the app doesn't fire when it's saved, and so the time zone (and daylight saving) is applied.
- **Action:** HTTP POST to the ARM REST API. The URI is built from the workflow's own ID, so no subscription ID is hard-coded:

```
concat('https://management.azure.com',
       split(workflow().id, '/providers/')[0],
       '/providers/Microsoft.Fabric/capacities/atlskiesf2/suspend?api-version=2023-11-01')
```

  The resume app uses `/resume` in place of `/suspend`. Authentication is the managed identity, with the audience left blank (the default is `https://management.azure.com/`).

## Lessons learned

- **A new role assignment can take 5–10 minutes to apply.** The first test of the resume app failed with a 403 `AuthorizationFailed` and succeeded on a rerun with no changes.
- **A 202 response means "accepted, still working."** The HTTP action waits until the operation is done, which took about 30 seconds for suspend.
- **The order of checks:** Azure checks permission before it looks at the capacity's state. So a 403 is always about access, never about whether the capacity is paused or running.
- **The Azure portal on a tablet** wouldn't accept paste into the designer's expression or code editors. Building the URI from `workflow().id` kept the typing short.

## If something fails

| Symptom | Likely cause | Fix |
|---|---|---|
| Pipeline failure email at about 6:15 | The capacity didn't resume | Check the run history of `la-atlskies-resume`. Then resume the capacity by hand and rerun the pipeline. |
| The capacity is still running on Monday afternoon | The pause app failed | Pause by hand. Check the run history of `la-atlskies-pause`. |
| HTTP 403 in a Logic App | The role is missing, or the identity was re-created | Check IAM on `atlskiesf2`. The object ID on the app's Identity page must match the role assignment. |
