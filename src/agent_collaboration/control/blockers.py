def open_blockers(state):
    for key, event in state["blockers"].items():
        yield {
            "job_id": state["job_id"], "id": key,
            "reason": event.get("reason") or event.get("category") or event.get("message"),
            "ref": event.get("card") or event.get("path") or
                   f"jobs/{state['job_id']}/events.jsonl#{event['seq']}",
        }
