import asyncio
from pathlib import Path

from aiokafka import TopicPartition
from aiokafka.admin import AIOKafkaAdminClient
from aiokafka.coordinator.protocol import ConsumerProtocolMemberAssignment
from aiokafka.errors import KafkaError
from aiokafka.partitioner import DefaultPartitioner

from clients.kafka import get_kafka_producer
from clients.postgres import get_pg_connection
from clients.redis import get_redis_storage
from repositories.advertisements import ItemRepository, UserRepository
from repositories.tasks import ModerationTaskRepository
from settings import CONSUMER_GROUP as GROUP
from settings import KAFKA_BOOTSTRAP
from settings import MODERATION_TOPIC as TOPIC
from workers.outbox_relay import publish_batch

PARTITIONS = [0, 1, 2]


def stable_assignments(responses):
    for response in responses:
        for error, group, state, _, _, members, *_ in response.groups:
            if error or group != GROUP or state != "Stable" or len(members) != 3:
                continue
            assignments = {
                member[0]: [
                    tp.partition
                    for tp in ConsumerProtocolMemberAssignment.decode(member[-1]).partitions()
                    if tp.topic == TOPIC
                ]
                for member in members
            }
            if sorted(assignments.values()) == [[0], [1], [2]]:
                return assignments
    return None


async def wait_for_assignment(admin):
    for _ in range(60):
        try:
            responses = await admin.describe_consumer_groups([GROUP])
            assignments = stable_assignments(responses)
            if assignments is not None:
                print("Verified assignments:", assignments, flush=True)
                return
        except KafkaError:
            pass
        await asyncio.sleep(1)
    raise RuntimeError("Three distinct partition assignments were not established")


async def publish_demo_tasks():
    tasks = {}
    async with get_pg_connection() as connection, get_redis_storage() as cache:
        seller = await UserRepository(connection).create("Demo", "Worker", False)
        items = ItemRepository(connection)
        for _ in range(100):
            item_id = await items.create(seller, "Demo ad", "Scaling check", 1, 0)
            partition = DefaultPartitioner()(str(item_id).encode(), PARTITIONS, PARTITIONS)
            if partition not in tasks:
                tasks[partition] = await ModerationTaskRepository(connection, cache).create(item_id)
            if len(tasks) == len(PARTITIONS):
                break
    if len(tasks) != len(PARTITIONS):
        raise RuntimeError("Could not create tasks for all partitions")
    async with get_kafka_producer() as producer:
        await publish_batch(producer)
    return list(tasks.values())


async def wait_for_results(admin, task_ids):
    for _ in range(60):
        offsets = await admin.list_consumer_group_offsets(
            GROUP, partitions=[TopicPartition(TOPIC, p) for p in PARTITIONS],
        )
        async with get_pg_connection() as connection:
            rows = await connection.fetch(
                "SELECT status, is_violation FROM moderation_results WHERE id = ANY($1::int[])",
                task_ids,
            )
        if (
            len(rows) == 3
            and all(row["status"] == "completed" and row["is_violation"] is True for row in rows)
            and all(offsets.get(TopicPartition(TOPIC, p)) is not None
                    and offsets[TopicPartition(TOPIC, p)].offset >= 1 for p in PARTITIONS)
        ):
            print("Verified completed tasks and committed offsets:", task_ids, flush=True)
            return
        await asyncio.sleep(1)
    raise RuntimeError("Tasks were not completed and committed on all three partitions")


async def main():
    from playwright.async_api import async_playwright, expect

    admin = AIOKafkaAdminClient(bootstrap_servers=KAFKA_BOOTSTRAP)
    await admin.start()
    try:
        await wait_for_assignment(admin)
        await wait_for_results(admin, await publish_demo_tasks())
        await wait_for_assignment(admin)
    finally:
        await admin.close()

    Path("logs").mkdir(exist_ok=True)
    async with async_playwright() as playwright:
        browser = await playwright.chromium.launch()
        page = await browser.new_page(viewport={"width": 1600, "height": 1000})
        await page.goto(f"http://localhost:8080/groups/{GROUP}/", wait_until="domcontentloaded", timeout=60000)
        await expect(page.get_by_text("assigned partitions: 3", exact=True)).to_be_visible(timeout=60000)
        await expect(page.locator(".groupDetails .consumerGroupCompleteID")).to_have_count(3, timeout=60000)
        await page.screenshot(path="logs/consumer-groups.png", full_page=True)
        await browser.close()


if __name__ == "__main__":
    asyncio.run(main())
