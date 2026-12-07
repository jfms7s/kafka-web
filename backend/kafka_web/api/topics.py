"""Topic endpoints (spec §2)."""

from fastapi import APIRouter

from kafka_web.api.deps import AdminDep
from kafka_web.api.schemas import TopicConfigView, TopicListView
from kafka_web.services import topics as topic_service

router = APIRouter()


@router.get("/clusters/{name}/topics")
def list_topics(name: str, admin: AdminDep) -> TopicListView:
    return TopicListView.model_validate({"topics": topic_service.list_topics(admin)})


@router.get("/clusters/{name}/topics/{topic}/config")
def topic_config(name: str, topic: str, admin: AdminDep) -> TopicConfigView:
    return TopicConfigView.model_validate(topic_service.describe_topic(admin, topic))
