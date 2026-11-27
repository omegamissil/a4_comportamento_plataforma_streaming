# Plataforma de Streaming com Arquitetura Distribuída (Simulação Didática)

Simulação didática em Python (`streaming_distribuido.py`) que demonstra como uma plataforma de streaming pode evoluir de um modelo centralizado para uma arquitetura distribuída com múltiplas instâncias, balanceamento de carga, autoescalonamento, recomposição após falha de nó, cache/CDN e controles básicos de segurança na entrada.

> **Nota:** Este projeto é uma abstração pedagógica em memória. Ele **não** realiza transmissão de vídeo real, **não** utiliza pacotes externos e **não** representa um *benchmark* ou infraestrutura de produção.

---

## Sumário

- [Conceitos Demonstrados](#conceitos-demonstrados)
- [Fluxo da Arquitetura Simulada](#fluxo-da-arquitetura-simulada)
- [Estrutura do Código](#estrutura-do-código)
- [Como Executar](#como-executar)
- [Cenários Executados no `main()`](#cenários-executados-no-main)
- [Fundamentação Acadêmica](#fundamentação-acadêmica)
  - [Introdução](#introdução)
  - [Metodologia](#metodologia)
  - [Conclusão](#conclusão)
  - [Referências Bibliográficas](#referências-bibliográficas)
- [Limitações e Próximos Passos](#limitações-e-próximos-passos)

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
```

---

## Estrutura do Código

* `Request`: *dataclass* com `user_id`, `video_id` e `token`.
* `SecurityGateway`: valida credenciais e aplica `max_requests_per_user` na execução atual.
* `DistributedCache`: gerencia o conjunto de `video_id` em cache (`contains` e `add`).
* `ServiceInstance`: representa um nó com `instance_id`, `capacity` e estado `healthy`.
* `LoadBalancer`: distribui requisições em *round-robin* entre nós saudáveis sem exceder a capacidade da rodada.
* `ServiceCluster`: gerencia instâncias, falhas simuladas e escalonamento horizontal ($\lceil \text{demand} / \text{capacity\_per\_instance} \rceil$, limitado por `max_instances`).
* `StreamingPlatform`: coordena segurança, cache, cluster e cálculo das métricas da rodada.
* `create_valid_requests()`, `print_report()` e `main()`: preparam dados de teste, imprimem relatórios e executam os 5 cenários comparativos.

---

## Como Executar

### Pré-requisitos

* **Python 3.10+** (utiliza apenas a biblioteca padrão: `dataclasses`, `math` e `typing`).

### Execução

1. Salve o código em um arquivo chamado `streaming_distribuido.py`.
2. Abra o terminal na pasta do arquivo.
3. Execute:

```bash
python streaming_distribuido.py
```

---

## Cenários Executados no `main()`

1. **Cenário 1 — Arquitetura centralizada:** 1 nó (`capacity=40`, `autoscale=False`) para 120 requisições com cache vazio.
2. **Cenário 2 — Escalabilidade horizontal e balanceamento:** inicia com 2 nós (`capacity=40`, `max_instances=4`, `autoscale=True`) para 120 requisições com cache vazio.
3. **Cenário 3 — Falha de nó e recomposição da capacidade:** inicia com 3 nós, marca `node-2` como indisponível e recompõe a capacidade para 120 requisições.
4. **Cenário 4 — Cache/CDN para conteúdo popular:** 100 requisições para `video-popular` já presente no cache inicial.
5. **Cenário 5 — Segurança: token e rate limiting:** testa token inválido, usuário inexistente, requisições válidas e limite de 2 requisições por usuário (`max_requests_per_user=2`).

---

## Fundamentação Acadêmica

### Introdução

Plataformas de streaming de vídeo enfrentam picos de demanda acentuados, requisitos contínuos de disponibilidade e necessidade de entregar conteúdos com baixa latência. Em arquiteturas inicialmente centralizadas — concentradas em um único servidor —, o crescimento simultâneo de usuários tende a saturar a capacidade de processamento e transforma a indisponibilidade de um único nó em ponto único de falha para todo o serviço.

Para superar essas limitações, sistemas modernos adotam arquiteturas distribuídas baseadas em escalabilidade horizontal, balanceamento de carga, mecanismos de recuperação de capacidade, cache/CDN (*Content Delivery Network*) e controles de entrada no *gateway*. Este trabalho apresenta uma simulação didática desenvolvida em Python (`streaming_distribuido.py`), utilizando apenas a biblioteca padrão, com o propósito de ilustrar o comportamento desses mecanismos em cenários controlados, sem simular transmissão real de mídia ou infraestrutura de produção.

### Metodologia

Para avaliar o comportamento de uma plataforma de streaming em transição de um modelo centralizado para uma arquitetura distribuída, desenvolveu-se uma simulação didática orientada a objetos em Python (`streaming_distribuido.py`), utilizando exclusivamente a biblioteca padrão da linguagem (`dataclasses`, `math` e `typing`). O fluxo das solicitações (`Request`) foi modelado em etapas sequenciais orquestradas pela classe `StreamingPlatform`: primeiramente, o `SecurityGateway` valida os tokens de acesso e aplica o limite de requisições por usuário (*rate limiting*); em seguida, o `DistributedCache` verifica a disponibilidade prévia do identificador do vídeo (*cache hit*), encaminhando apenas os *cache misses* ao `ServiceCluster`, o qual gerencia instâncias com capacidade limitada (`ServiceInstance`), realiza o autoescalonamento horizontal conforme a demanda ($\lceil \text{demand} / \text{capacity\_per\_instance} \rceil$, respeitando `max_instances`) e distribui a carga entre os nós saudáveis por meio do algoritmo *round-robin* implementado no `LoadBalancer`. Por fim, a função `main()` executa cinco cenários controlados — arquitetura centralizada sem escalonamento, escalabilidade horizontal com balanceamento, recomposição após falha simulada de nó, atendimento de conteúdo popular via cache e filtragem de segurança por token e *rate limiting* — consolidando métricas quantitativas de requisições atendidas, rejeitadas, distribuição por instância e taxa de sucesso da simulação.

### Conclusão

A simulação evidencia, de forma objetiva e reprodutível, como a decomposição da plataforma em componentes especializados mitiga gargalos típicos de arquiteturas centralizadas. A adição de instâncias e a distribuição *round-robin* com respeito à capacidade individual ampliam o atendimento em picos de demanda, enquanto a detecção de nós indisponíveis aliada à recomposição do cluster ilustra a manutenção da capacidade operacional frente a falhas. Paralelamente, o uso de cache para conteúdos recorrentes reduz o tráfego direcionado à origem, e o *gateway* demonstra como validação de tokens e *rate limiting* filtram acessos indevidos ou abusivos antes do processamento.

Por se tratar de uma abstração pedagógica em memória, os resultados não equivalem a *benchmarks* de desempenho reais nem contemplam aspectos essenciais de produção — como protocolos de rede, *streaming* adaptativo, armazenamento de objetos, distribuição geográfica de CDN, TLS, gestão de chaves, DRM, observabilidade e tolerância a falhas entre zonas ou regiões —, constituindo uma base conceitual para estudos e experimentações posteriores.

### Referências Bibliográficas

1. COULOURIS, George; DOLLIMORE, Jean; KINDBERG, Tim; BLAIR, Gordon. **Sistemas distribuídos**: conceitos e projeto. 5. ed. Porto Alegre: Bookman, 2013.
2. TANENBAUM, Andrew S.; VAN STEEN, Maarten. **Sistemas distribuídos**: princípios e paradigmas. 2. ed. São Paulo: Pearson Prentice Hall, 2007.
3. KLEPPMANN, Martin. **Designing data-intensive applications**: the big ideas behind reliable, scalable, and maintainable systems. Sebastopol: O'Reilly Media, 2017.
4. PYTHON SOFTWARE FOUNDATION. **Python 3 documentation**: the Python standard library (`dataclasses`, `math`, `typing`). Disponível em: https://docs.python.org/3/library/. Acesso em: 27 nov. 2026.

---

## Limitações e Próximos Passos

Em sistemas reais de streaming, também são necessários protocolos de rede, *streaming* adaptativo, armazenamento de objetos, CDN distribuída geograficamente, TLS, gestão de chaves, DRM, *rate limiting* distribuído com relógio/janelas reais, políticas de *scale-in*, observabilidade, redundância multizona/multirregião e testes de carga.