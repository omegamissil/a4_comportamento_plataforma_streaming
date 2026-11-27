# Plataforma de Streaming com Arquitetura Distribuída (Simulação Didática)

Simulação didática em Python (`streaming_distribuido.py`) que demonstra como uma plataforma de streaming pode evoluir de um modelo centralizado para uma arquitetura distribuída com múltiplas instâncias, balanceamento de carga, autoescalonamento, recomposição após falha de nó, cache/CDN e controles básicos de segurança na entrada.

> **Nota:** Este projeto é uma abstração pedagógica em memória. Ele **não** realiza transmissão de vídeo real, **não** utiliza pacotes externos e **não** representa um *benchmark* ou infraestrutura de produção.

---

## Conceitos Demonstrados

* **Escalabilidade horizontal:** adição de instâncias de serviço (`node-N`) em vez de depender apenas do crescimento de um único nó.
* **Balanceamento de carga:** distribuição *round-robin* entre instâncias saudáveis respeitando a capacidade máxima de cada nó por rodada.
* **Disponibilidade e tolerância a falhas:** simulação de indisponibilidade de nó (`fail_instance`) e recomposição da capacidade ativa via autoescalonamento.
* **Cache / CDN:** atendimento de identificadores de vídeo já em cache (*hit*) sem consultar a origem e inclusão de novos itens após processamento na origem (*miss*).
* **Segurança básica:** validação de `token` por `user_id` e limitação de requisições por usuário (*rate limiting*) no gateway de entrada.

---

## Fluxo da Arquitetura Simulada

```text
Usuário
   │
   ▼
SecurityGateway (valida token e aplica rate limiting)
   │
   ▼
DistributedCache ──(cache hit)──▶ Atendido sem ir à origem
   │
   │ (cache miss)
   ▼
ServiceCluster / LoadBalancer (autoescalonamento + round-robin)
   │
   ├──▶ Instância 1
   ├──▶ Instância 2
   └──▶ Instância N ──▶ Serviço de origem / Armazenamento conceitual