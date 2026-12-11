from collections.abc import Awaitable, Callable, Sequence
from dataclasses import replace
from typing import Any
from unittest import mock

import aiohttp.web
import neuro_config_client
import pytest
from aiohttp.test_utils import TestClient
from jose import jwt
from neuro_auth_client import AuthClient, Permission, User as AuthUser
from neuro_auth_client.client import ClientSubTreeViewRoot
from neuro_auth_client.security import AuthScheme, setup_security

from platform_api.cluster import ClusterConfigRegistry
from platform_api.handlers import JobsHandler
from platform_api.orchestrator.job import JobRecord
from platform_api.orchestrator.job_request import JobRequest, JobStatus
from platform_api.orchestrator.jobs_service import JobsService

from .conftest import MockJobsStorage
from .test_models import make_access_tree

ClientFactory = Callable[..., Awaitable[TestClient[Any, Any]]]


class _AuthClient(AuthClient):
    def __init__(self, trees: dict[str, dict[str, str]]) -> None:
        self.trees = trees

    @property
    def is_anonymous_access_allowed(self) -> bool:
        return False

    async def get_user(self, name: str, token: str | None = None) -> AuthUser:
        return AuthUser(name=name)

    async def get_permissions_tree(
        self, name: str, resource: str, depth: int | None = None
    ) -> ClientSubTreeViewRoot:
        return make_access_tree(self.trees.get(name, {}))

    async def get_missing_permissions(
        self,
        name: str,
        permissions: Sequence[Permission | Sequence[Permission]],
        token: str | None = None,
    ) -> Sequence[Permission]:
        tree = make_access_tree(self.trees.get(name, {}))
        missing: list[Permission] = []
        for item in permissions:
            alternatives = [item] if isinstance(item, Permission) else item
            if not any(tree.allows(perm) for perm in alternatives):
                missing.extend(alternatives)
        return missing


class TestJobsHandlerGetAll:
    @pytest.fixture
    def auth_client(self) -> _AuthClient:
        return _AuthClient({})

    @pytest.fixture
    async def client(
        self,
        aiohttp_client: ClientFactory,
        jobs_service: JobsService,
        auth_client: _AuthClient,
        cluster_config: neuro_config_client.Cluster,
        cluster_config_registry: ClusterConfigRegistry,
    ) -> TestClient[Any, Any]:
        await cluster_config_registry.replace(
            replace(
                cluster_config,
                name="second-cluster",
                orchestrator=replace(
                    cluster_config.orchestrator,
                    job_hostname_template="{job_id}.jobs.second",
                ),
            )
        )
        app = aiohttp.web.Application()
        jobs_app = aiohttp.web.Application()
        jobs_app["jobs_service"] = jobs_service
        jobs_app["auth_client"] = auth_client
        JobsHandler(app=jobs_app, config=mock.Mock()).register(jobs_app)
        app.add_subapp("/jobs", jobs_app)
        await setup_security(
            app=app, auth_client=auth_client, auth_scheme=AuthScheme.BEARER
        )
        return await aiohttp_client(app)

    @pytest.fixture
    def create_job(
        self,
        mock_jobs_storage: MockJobsStorage,
        job_request_factory: Callable[[], JobRequest],
    ) -> Callable[..., Awaitable[JobRecord]]:
        async def _create(
            org_project_hash: bytes | None = None, **kwargs: Any
        ) -> JobRecord:
            record = JobRecord.create(
                request=job_request_factory(), name="test-job", **kwargs
            )
            if org_project_hash is not None:
                record = replace(record, org_project_hash=org_project_hash)
            await mock_jobs_storage.set_job(record)
            return record

        return _create

    async def _get_job_ids(
        self,
        client: TestClient[Any, Any],
        user_name: str,
        hostname: str | None = None,
        **params: str | list[str],
    ) -> list[str]:
        if hostname is not None:
            params["hostname"] = hostname
        token = jwt.encode({"identity": user_name}, "secret", algorithm="HS256")
        async with client.get(
            "/jobs",
            params=params,
            headers={"Authorization": f"Bearer {token}"},
        ) as resp:
            assert resp.status == aiohttp.web.HTTPOk.status_code, await resp.text()
            payload = await resp.json()
        return [job["id"] for job in payload["jobs"]]

    async def _get_job_status(
        self, client: TestClient[Any, Any], user_name: str, job_id: str
    ) -> int:
        token = jwt.encode({"identity": user_name}, "secret", algorithm="HS256")
        async with client.get(
            f"/jobs/{job_id}", headers={"Authorization": f"Bearer {token}"}
        ) as resp:
            return resp.status

    @pytest.mark.parametrize(
        ("cluster_name", "status"),
        (
            ("test-cluster", JobStatus.CANCELLED),
            ("test-cluster", JobStatus.SUCCEEDED),
            ("second-cluster", JobStatus.RUNNING),
        ),
        ids=("finished-cancelled", "finished-succeeded", "different-domain"),
    )
    async def test_hostname_lookup_returns_only_active_jobs_with_exact_host(
        self,
        client: TestClient[Any, Any],
        auth_client: _AuthClient,
        create_job: Callable[..., Awaitable[JobRecord]],
        cluster_name: str,
        status: JobStatus,
    ) -> None:
        job = await create_job(
            cluster_name="test-cluster",
            org_name="org",
            project_name="project",
            owner="user",
            status=JobStatus.RUNNING,
        )
        await create_job(
            org_project_hash=job.org_project_hash,
            cluster_name=cluster_name,
            org_name="org2",
            project_name="project2",
            owner="user2",
            status=status,
        )
        auth_client.trees.update(
            user={"test-cluster/org/project": "read"},
            shareduser={f"test-cluster/org/project/{job.id}": "read"},
            reader={"test-cluster": "read", "second-cluster": "read"},
        )
        hostname = f"test-job--{job.org_project_hash.hex()}.jobs"

        assert await self._get_job_ids(client, "user", hostname) == [job.id]
        assert await self._get_job_ids(client, "shareduser", hostname) == [job.id]
        assert await self._get_job_ids(client, "reader", hostname) == [job.id]

    async def test_hostname_lookup_requires_read_access_to_all_jobs_with_host(
        self,
        client: TestClient[Any, Any],
        auth_client: _AuthClient,
        create_job: Callable[..., Awaitable[JobRecord]],
    ) -> None:
        job = await create_job(
            cluster_name="test-cluster",
            org_name="org",
            project_name="project",
            owner="user",
            status=JobStatus.RUNNING,
        )
        job2 = await create_job(
            org_project_hash=job.org_project_hash,
            cluster_name="test-cluster",
            org_name="org2",
            project_name="project2",
            owner="user2",
            status=JobStatus.RUNNING,
        )
        auth_client.trees.update(
            user={"test-cluster/org/project": "read"},
            user2={"test-cluster/org2/project2": "read"},
            reader={"test-cluster": "read"},
        )
        hostname = f"test-job--{job.org_project_hash.hex()}.jobs"

        assert await self._get_job_ids(client, "user", hostname) == []
        assert await self._get_job_ids(client, "user2", hostname) == []
        assert set(await self._get_job_ids(client, "reader", hostname)) == {
            job.id,
            job2.id,
        }

    async def test_hostname_lookup_applies_limit_after_host_match(
        self,
        client: TestClient[Any, Any],
        auth_client: _AuthClient,
        create_job: Callable[..., Awaitable[JobRecord]],
    ) -> None:
        await create_job(
            cluster_name="test-cluster",
            org_name="org",
            project_name="project",
            owner="user",
            status=JobStatus.CANCELLED,
        )
        job = await create_job(
            cluster_name="test-cluster",
            org_name="org",
            project_name="project",
            owner="user",
            status=JobStatus.RUNNING,
        )
        auth_client.trees.update(user={"test-cluster/org/project": "read"})
        hostname = f"test-job--{job.org_project_hash.hex()}.jobs"

        assert await self._get_job_ids(client, "user", hostname, limit="1") == [job.id]

    async def test_hostname_lookup_by_job_id(
        self,
        client: TestClient[Any, Any],
        auth_client: _AuthClient,
        create_job: Callable[..., Awaitable[JobRecord]],
    ) -> None:
        job = await create_job(
            cluster_name="test-cluster",
            org_name="org",
            project_name="project",
            owner="user",
            status=JobStatus.RUNNING,
        )
        auth_client.trees.update(
            user={"test-cluster/org/project": "read"},
            user2={"test-cluster/org2/project2": "read"},
        )

        assert await self._get_job_ids(client, "user", f"{job.id}.jobs") == [job.id]
        assert await self._get_job_ids(client, "user", f"{job.id}.jobs.second") == []
        assert await self._get_job_ids(client, "user2", f"{job.id}.jobs") == []

    async def test_shared_job_permission_on_job_path_gives_access(
        self,
        client: TestClient[Any, Any],
        auth_client: _AuthClient,
        create_job: Callable[..., Awaitable[JobRecord]],
    ) -> None:
        job = await create_job(
            cluster_name="test-cluster",
            org_name="org",
            project_name="project",
            owner="user",
            status=JobStatus.RUNNING,
        )
        auth_client.trees.update(
            shareduser={f"test-cluster/org/project/{job.id}": "read"}
        )

        assert await self._get_job_ids(
            client, "shareduser", cluster_name="test-cluster"
        ) == [job.id]
        assert await self._get_job_ids(client, "shareduser", f"{job.id}.jobs") == [
            job.id
        ]
        assert (
            await self._get_job_status(client, "shareduser", job.id)
            == aiohttp.web.HTTPOk.status_code
        )

    async def test_list_applies_shared_job_permission_only_on_job_path(
        self,
        client: TestClient[Any, Any],
        auth_client: _AuthClient,
        create_job: Callable[..., Awaitable[JobRecord]],
    ) -> None:
        job = await create_job(
            cluster_name="test-cluster",
            org_name="org",
            project_name="project",
            owner="user",
            status=JobStatus.RUNNING,
        )
        auth_client.trees.update(user2={f"test-cluster/org2/project2/{job.id}": "read"})

        assert (
            await self._get_job_ids(client, "user2", cluster_name="test-cluster") == []
        )
        assert (
            await self._get_job_status(client, "user2", job.id)
            == aiohttp.web.HTTPForbidden.status_code
        )

    async def test_hostname_lookup_applies_shared_job_permission_only_on_job_path(
        self,
        client: TestClient[Any, Any],
        auth_client: _AuthClient,
        create_job: Callable[..., Awaitable[JobRecord]],
    ) -> None:
        job = await create_job(
            cluster_name="test-cluster",
            org_name="org",
            project_name="project",
            owner="user",
            status=JobStatus.RUNNING,
        )
        auth_client.trees.update(user2={f"test-cluster/org2/project2/{job.id}": "read"})

        assert await self._get_job_ids(client, "user2", f"{job.id}.jobs") == []

    @pytest.mark.parametrize(
        "permission_path",
        (
            "second-cluster/org/project",
            "test-cluster/org2/project",
            "test-cluster/org/project2",
        ),
        ids=("cluster", "org", "project"),
    )
    async def test_shared_job_permission_applies_only_when_each_path_part_matches(
        self,
        client: TestClient[Any, Any],
        auth_client: _AuthClient,
        create_job: Callable[..., Awaitable[JobRecord]],
        permission_path: str,
    ) -> None:
        job = await create_job(
            cluster_name="test-cluster",
            org_name="org",
            project_name="project",
            owner="user",
            status=JobStatus.RUNNING,
        )
        auth_client.trees.update(user2={f"{permission_path}/{job.id}": "read"})

        assert (
            await self._get_job_ids(
                client, "user2", cluster_name=["test-cluster", "second-cluster"]
            )
            == []
        )
        assert await self._get_job_ids(client, "user2", f"{job.id}.jobs") == []
