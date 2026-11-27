#!/usr/bin/env python3
# -*- coding: utf-8 -*-

from dataclasses import dataclass
from math import ceil
from typing import Dict, List, Tuple


@dataclass
class Request:
    user_id: str
    video_id: str
    token: str


class SecurityGateway:
    def __init__(self, valid_tokens: Dict[str, str], max_requests_per_user: int):
        self.valid_tokens = valid_tokens
        self.max_requests_per_user = max_requests_per_user

    def filter_requests(
        self, requests: List[Request]
    ) -> Tuple[List[Request], int, int]:
        authorized = []
        invalid_token_count = 0
        rate_limited_count = 0
        requests_per_user: Dict[str, int] = {}

        for request in requests:
            expected_token = self.valid_tokens.get(request.user_id)
            if expected_token is None or request.token != expected_token:
                invalid_token_count += 1
                continue

            current_count = requests_per_user.get(request.user_id, 0)
            if current_count >= self.max_requests_per_user:
                rate_limited_count += 1
                continue

            requests_per_user[request.user_id] = current_count + 1
            authorized.append(request)

        return authorized, invalid_token_count, rate_limited_count


class DistributedCache:
    def __init__(self, cached_video_ids=None):
        self.cached_video_ids = set(cached_video_ids or [])

    def contains(self, video_id: str) -> bool:
        return video_id in self.cached_video_ids

    def add(self, video_id: str) -> None:
        self.cached_video_ids.add(video_id)


@dataclass
class ServiceInstance:
    instance_id: str
    capacity: int
    healthy: bool = True


class LoadBalancer:
    def __init__(self):
        self.next_instance_index = 0

    def distribute(
        self, requests: List[Request], instances: List[ServiceInstance]
    ) -> Tuple[List[Request], List[Request], Dict[str, int]]:
        healthy_instances = [instance for instance in instances if instance.healthy]
        if not healthy_instances:
            return [], list(requests), {}

        processed = []
        pending = []
        usage = {instance.instance_id: 0 for instance in healthy_instances}

        for request in requests:
            assigned = False
            for _ in range(len(healthy_instances)):
                index = self.next_instance_index % len(healthy_instances)
                instance = healthy_instances[index]
                self.next_instance_index += 1

                if usage[instance.instance_id] < instance.capacity:
                    usage[instance.instance_id] += 1
                    processed.append(request)
                    assigned = True
                    break

            if not assigned:
                pending.append(request)

        return processed, pending, usage


class ServiceCluster:
    def __init__(
        self,
        initial_instances: int,
        capacity_per_instance: int,
        max_instances: int,
    ):
        self.capacity_per_instance = capacity_per_instance
        self.max_instances = max_instances
        self.instances: List[ServiceInstance] = [
            ServiceInstance(
                instance_id=f"node-{number}",
                capacity=capacity_per_instance,
            )
            for number in range(1, initial_instances + 1)
        ]
        self.load_balancer = LoadBalancer()

    def active_instances(self) -> List[ServiceInstance]:
        return [instance for instance in self.instances if instance.healthy]

    def fail_instance(self, instance_id: str) -> bool:
        for instance in self.instances:
            if instance.instance_id == instance_id:
                instance.healthy = False
                return True
        return False

    def scale_for_demand(self, demand: int) -> int:
        desired_instances = ceil(demand / self.capacity_per_instance) if demand else 0
        desired_instances = min(desired_instances, self.max_instances)
        active_count = len(self.active_instances())

        while active_count < desired_instances and len(self.instances) < self.max_instances:
            next_number = len(self.instances) + 1
            new_instance = ServiceInstance(
                instance_id=f"node-{next_number}",
                capacity=self.capacity_per_instance,
            )
            self.instances.append(new_instance)
            active_count += 1

        return len(self.active_instances())

    def process(self, requests: List[Request]):
        return self.load_balancer.distribute(requests, self.instances)


class StreamingPlatform:
    def __init__(
        self,
        gateway: SecurityGateway,
        cache: DistributedCache,
        cluster: ServiceCluster,
    ):
        self.gateway = gateway
        self.cache = cache
        self.cluster = cluster

    def process_requests(self, requests: List[Request], autoscale: bool = True):
        authorized, invalid_tokens, rate_limited = (
            self.gateway.filter_requests(requests)
        )

        cache_hits = []
        cache_misses = []
        for request in authorized:
            if self.cache.contains(request.video_id):
                cache_hits.append(request)
            else:
                cache_misses.append(request)

        if autoscale:
            active_after_scaling = self.cluster.scale_for_demand(len(cache_misses))
        else:
            active_after_scaling = len(self.cluster.active_instances())

        origin_processed, origin_failed, distribution = self.cluster.process(
            cache_misses
        )

        for request in origin_processed:
            self.cache.add(request.video_id)

        successful = len(cache_hits) + len(origin_processed)
        rejected = invalid_tokens + rate_limited + len(origin_failed)
        total = len(requests)
        success_rate = (successful / total * 100) if total else 0.0

        return {
            "received": total,
            "authorized": len(authorized),
            "invalid_tokens": invalid_tokens,
            "rate_limited": rate_limited,
            "cache_hits": len(cache_hits),
            "cache_misses": len(cache_misses),
            "origin_processed": len(origin_processed),
            "origin_failed": len(origin_failed),
            "successful": successful,
            "failed_or_rejected": rejected,
            "success_rate": success_rate,
            "active_instances": active_after_scaling,
            "distribution": distribution,
        }


def create_valid_requests(quantity: int, prefix: str = "user"):
    tokens = {}
    requests = []
    for number in range(1, quantity + 1):
        user_id = f"{prefix}-{number:03d}"
        token = f"token-{number:03d}"
        tokens[user_id] = token
        requests.append(
            Request(
                user_id=user_id,
                video_id=f"video-{number:03d}",
                token=token,
            )
        )
    return requests, tokens


def print_report(title: str, result: dict, cluster: ServiceCluster):
    print("\n" + "=" * 72)
    print(title)
    print("=" * 72)
    print(f"Requisições recebidas:          {result['received']}")
    print(f"Requisições autorizadas:        {result['authorized']}")
    print(f"Tokens inválidos:               {result['invalid_tokens']}")
    print(f"Bloqueadas por rate limiting:   {result['rate_limited']}")
    print(f"Cache hits:                     {result['cache_hits']}")
    print(f"Cache misses:                   {result['cache_misses']}")
    print(f"Processadas na origem:          {result['origin_processed']}")
    print(f"Não processadas na origem:      {result['origin_failed']}")
    print(f"Total concluído:                {result['successful']}")
    print(f"Falhas/bloqueios:               {result['failed_or_rejected']}")
    print(f"Taxa de sucesso da simulação:   {result['success_rate']:.1f}%")
    print(f"Instâncias ativas:              {result['active_instances']}")

    if result["distribution"]:
        print("Distribuição por instância:")
        for instance_id, quantity in result["distribution"].items():
            print(f"  - {instance_id}: {quantity} requisições")

    print("Instâncias cadastradas:")
    for instance in cluster.instances:
        status = "ATIVA" if instance.healthy else "INDISPONÍVEL"
        print(f"  - {instance.instance_id}: {status}")


def main():
    requests, tokens = create_valid_requests(120, prefix="central")
    central_gateway = SecurityGateway(tokens, max_requests_per_user=5)
    central_cache = DistributedCache()
    central_cluster = ServiceCluster(1, 40, 1)
    central_platform = StreamingPlatform(
        central_gateway, central_cache, central_cluster
    )
    print_report(
        "CENÁRIO 1 — ARQUITETURA CENTRALIZADA",
        central_platform.process_requests(requests, autoscale=False),
        central_cluster,
    )

    requests, tokens = create_valid_requests(120, prefix="distributed")
    distributed_gateway = SecurityGateway(tokens, max_requests_per_user=5)
    distributed_cache = DistributedCache()
    distributed_cluster = ServiceCluster(2, 40, 4)
    distributed_platform = StreamingPlatform(
        distributed_gateway, distributed_cache, distributed_cluster
    )
    print_report(
        "CENÁRIO 2 — ESCALABILIDADE HORIZONTAL E BALANCEAMENTO",
        distributed_platform.process_requests(requests, autoscale=True),
        distributed_cluster,
    )

    requests, tokens = create_valid_requests(120, prefix="failure")
    failure_gateway = SecurityGateway(tokens, max_requests_per_user=5)
    failure_cache = DistributedCache()
    failure_cluster = ServiceCluster(3, 40, 4)
    failure_cluster.fail_instance("node-2")
    failure_platform = StreamingPlatform(
        failure_gateway, failure_cache, failure_cluster
    )
    print_report(
        "CENÁRIO 3 — FALHA DE NÓ E RECOMPOSIÇÃO DA CAPACIDADE",
        failure_platform.process_requests(requests, autoscale=True),
        failure_cluster,
    )

    # ALTERADO NO CENÁRIO 4: 120 requisições (50 video-popular-1, 50 video-popular-2, 20 video-novo)
    requests, tokens = create_valid_requests(120, prefix="cache")
    for idx, request in enumerate(requests, start=1):
        if idx <= 50:
            request.video_id = "video-popular-1"
        elif idx <= 100:
            request.video_id = "video-popular-2"
        else:
            request.video_id = "video-novo"

    cache_gateway = SecurityGateway(tokens, max_requests_per_user=5)
    warm_cache = DistributedCache(
        cached_video_ids={"video-popular-1", "video-popular-2"}
    )
    cache_cluster = ServiceCluster(2, 40, 4)
    cache_platform = StreamingPlatform(cache_gateway, warm_cache, cache_cluster)
    cache_result = cache_platform.process_requests(requests, autoscale=True)
    print_report(
        "CENÁRIO 4 (ALTERADO) — CACHE MISTO (2 VÍDEOS POPULARES + CACHE MISS)",
        cache_result,
        cache_cluster,
    )

    security_requests = [
        Request("ana", "video-001", "token-ana"),
        Request("ana", "video-002", "token-ana"),
        Request("ana", "video-003", "token-ana"),
        Request("bruno", "video-004", "token-errado"),
        Request("diego", "video-005", "token-diego"),
        Request("carla", "video-006", "token-carla"),
    ]
    security_tokens = {
        "ana": "token-ana",
        "bruno": "token-bruno",
        "diego": "token-diego",
    }
    security_gateway = SecurityGateway(security_tokens, max_requests_per_user=2)
    security_cache = DistributedCache(
        cached_video_ids={"video-001", "video-002", "video-005"}
    )
    security_cluster = ServiceCluster(2, 40, 4)
    security_platform = StreamingPlatform(
        security_gateway, security_cache, security_cluster
    )
    print_report(
        "CENÁRIO 5 — SEGURANÇA: TOKEN E RATE LIMITING",
        security_platform.process_requests(security_requests, autoscale=True),
        security_cluster,
    )


if __name__ == "__main__":
    main()