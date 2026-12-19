import asyncio

from experiments.lib2 import (history_stats, is_status, is_waiting, stack, unique_key,
                              wait_for_view)


async def main():
    async with stack() as s:
        params = {"approval_mode": "always", "sim": {"inter_step_delay_s": 3.0}}
        job = await s.api.create("smoke", unique_key("smoke"), 300, params)
        view = await wait_for_view(s.api, job, is_waiting)
        print("waiting:", view["status"], view["approval_id"])

        first = await s.api.approve(job, "smoke-1", view["approval_id"])
        second = await s.api.approve(job, "smoke-1", view["approval_id"])
        print("first:", first.status, first.outcome, f"rtt={first.rtt_s:.3f}s")
        print("second:", second.status, second.outcome)

        final = await wait_for_view(s.api, job, is_status("SUCCEEDED"), timeout=60)
        print("final:", final["status"], final["actions"], final["event_counts"],
              final["event_latencies"])

        late = await s.api.approve(job, "smoke-2", view["approval_id"])
        print("late:", late.status, late.outcome, late.body.get("state"))

        stats = await history_stats(s.client, job)
        stats.pop("event_type_counts")
        print("history:", stats)


if __name__ == "__main__":
    asyncio.run(main())