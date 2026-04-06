This is a challenge by Coodesh

# Fake FIX OMS

## Como rodar

Pre-requisitos:
- Docker
- QuickFix (usando FIX4.4)
- C++ (11/14)

Na raiz do projeto:

    docker compose build [--no-cache] [--build-arg BUILD_TYPE=Debug]
    docker compose up --build

Opcoes:
    docker compose up [server|client]
    CLIENT_ID=CLIENT_2 docker compose run --rm client ./build/client benchmark 1000 keepalive

---

## O que deve aconecer

Voce vera no terminal:

    [SERVER] Running on port 5001...
    [CLIENT] Logon successful
    [CLIENT] Messages: 100000
    [CLIENT] Average latency: ~0.2 ms

---

## Checklist de validacao

- [ ] Server inicia sem erro
- [ ] Client conecta (Logon successful)
- [ ] 100.000 mensagens sao processadas
- [ ] Latencia media < 1 ms
- [ ] Execucao termina sem travar

---

## Modos do client

Foi escrito dois modos:

### 1. Benchmark (padrao)

Executa envio automatico de mensagens para medir latencia (new order, cancel valido e cancel invalido).

Exemplo:

    ./client [benchmark 100000]

Resultado esperado:

    Messages: 100000
    Average latency: ~0.2 ms

---

### 2. Service (modo interativo)

Permite enviar comandos manualmente via TCP.

Executar:

    ./client service

Em outro terminal:

#### Nova ordem

    echo "NEW PETR4 BUY 100 10.50 1" | nc localhost 7000

#### Cancelamento

    echo "CANCEL 1" | nc localhost 7000

---

## Snapshot

Com o server de pe:

    nc localhost 6000

Deve retornar o livro de ordens (validas) agrupadas por simbolo e lado.

---

## Features requisitadas

- Envia e cancela ordens via FIX
- Valida dados (simbolo, quantidade, preco, lado)
- Mantem o livro de ordens em memoria
- Respeita ordenacao por preco e prioridade de chegada

---

## Resultado esperado

- Latencia media:
  - ~0.13 ms (host local - WSL2 no MSWin10)
  - ~0.2 ms (Docker)

- Requisito atendido: < 1 ms

## Limitacoes

Muitas ^^... mas a mais irritante e ter um unico SenderCompId no client (ou seja, dois clientes compartilham o mesmo id). TODO: fazer o cfg do client receber um valor externo para o SenderCompId
