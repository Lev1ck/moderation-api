import asyncio
from pathlib import Path

from aiokafka.admin import AIOKafkaAdminClient
from aiokafka.coordinator.protocol import ConsumerProtocolMemberAssignment
from playwright.async_api import async_playwright

GROUP = "moderation-worker"
TOPIC = "moderation.requests"


async def wait_for_assignment():
    admin = AIOKafkaAdminClient(bootstrap_servers="localhost:9092")
    await admin.start()
    try:
        for _ in range(60):
            groups = await admin.describe_consumer_groups([GROUP])
            group = groups[0]
            assignments = [
                ConsumerProtocolMemberAssignment.decode(member.member_assignment).assignment
                for member in group.members
            ]
            if group.state == "Stable" and len(assignments) == 3:
                partitions = [
                    [p for topic, ids in assignment if topic == TOPIC for p in ids]
                    for assignment in assignments
                ]
                if sorted(partitions) == [[0], [1], [2]]:
                    print("Verified assignments:", partitions)
                    return
            await asyncio.sleep(1)
        raise RuntimeError("Three distinct partition assignments were not established")
    finally:
        await admin.close()


async def main():
    await wait_for_assignment()
    async with async_playwright() as playwright:
        browser = await playwright.chromium.launch()
        page = await browser.new_page(viewport={"width": 1600, "height": 1000})
        await page.goto("http://localhost:8080", wait_until="domcontentloaded", timeout=60000)
        await page.get_by_text("Consumer Groups", exact=True).first.click(timeout=60000)
        await page.get_by_text(GROUP, exact=True).first.click(timeout=60000)
        await page.get_by_text(GROUP, exact=True).first.wait_for(timeout=30000)
        await page.screenshot(path="logs/consumer-groups.png", full_page=True)
        await browser.close()


if __name__ == "__main__":
    asyncio.run(main())
