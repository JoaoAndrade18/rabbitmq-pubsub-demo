# 📖 Guia de Conceitos — RabbitMQ Pub/Sub

Material de apoio da demo. Serve como **cola de aula** e como referência de
**todos os campos** do dashboard. Leitura recomendada: do começo ao fim na
primeira vez; depois, use como consulta.

---

## 1. O modelo mental (a analogia do Correio)

O RabbitMQ é um **intermediário de mensagens**: quem envia não fala direto com
quem recebe. Tudo passa por um "Correio" central, o que **desacopla** os
programas (o remetente não sabe — nem precisa saber — quantos recebem).

```
  PUBLISHER          EXCHANGE             QUEUE          SUBSCRIBER
  (remetente)        (triagem)        (caixa postal)     (leitor)

   [envia] --rk-->  ( EXCHANGE )  --bind-->  [ fila A ]  -->  (consumidor 1)
                         |
                         '--------bind-->     [ fila B ]  -->  (consumidor 2)
```

| Termo | No Correio | O que é de verdade |
|---|---|---|
| **Publisher** | remetente | programa que **envia** mensagens |
| **Exchange** | agência de triagem | recebe a mensagem e **decide pra onde ela vai** |
| **Routing key** | endereço na carta | "etiqueta" de texto que acompanha a mensagem |
| **Binding** | regra de entrega | liga uma fila à exchange: "o que casar com X cai aqui" |
| **Queue (fila)** | caixa postal | onde a mensagem **espera** ser consumida |
| **Subscriber / Consumer** | quem abre a caixa | programa que **recebe** e processa |
| **ack** | dar baixa | confirmação de que processou com sucesso |

> 🔑 **A regra de ouro:** o publisher entrega na **exchange**, nunca direto na
> fila. A exchange é quem roteia, usando o **tipo** dela + as **bindings** das
> filas. Trocar isso de figura é a causa de 90% da confusão inicial.

---

## 2. Os 4 tipos de exchange

O **tipo** da exchange define *como* ela decide o destino. É o conceito mais
importante de todos.

### 2.1 `fanout` — broadcast (manda pra todo mundo)

Ignora a routing key e **copia a mensagem pra TODAS as filas ligadas a ela**.

- **Quando usar:** notificações que todos os interessados precisam receber
  (ex: "o preço mudou", "novo post publicado").
- **Analogia:** rádio. Quem está sintonizado ouve tudo; quem transmite não
  escolhe ouvintes.

```
publisher ──▶ [fanout] ──▶ fila A ──▶ sub 1   (recebe tudo)
                       └─▶ fila B ──▶ sub 2   (recebe tudo)
```

### 2.2 `direct` — roteamento por chave exata

Entrega a mensagem nas filas cuja **binding key é EXATAMENTE igual** à routing
key da mensagem.

- **Quando usar:** separar por categoria fixa (ex: níveis de log `info`,
  `warning`, `error`).
- **Exemplo:** mensagem com routing key `error` só cai nas filas que fizeram
  bind com `error`.

```
msg (rk="error") ──▶ [direct] ──▶ fila "só erros"  (bind: error)  ✅
                               └▶ fila "infos"     (bind: info)    ❌ ignora
```

### 2.3 `topic` — roteamento por padrão (com curingas)

Como o `direct`, mas a binding key pode ter **curingas**, e a routing key usa
**palavras separadas por ponto** (ex: `pedido.criado`, `log.erro`):

- `*` (asterisco) casa com **exatamente uma** palavra.
- `#` (cerquilha) casa com **zero ou mais** palavras.

| Binding key | Casa com | Não casa com |
|---|---|---|
| `pedido.*` | `pedido.criado`, `pedido.pago` | `pedido.item.novo`, `log.erro` |
| `*.erro` | `log.erro`, `pagamento.erro` | `erro`, `log.sistema.erro` |
| `pedido.#` | `pedido`, `pedido.criado`, `pedido.item.x` | `log.erro` |
| `#` | **tudo** | — |

- **Quando usar:** o caso mais flexível e comum. Roteamento por "assunto"
  hierárquico.
- **Analogia:** assinar tópicos de um jornal: "quero tudo de `esportes.*`".

### 2.4 `headers` — roteamento por cabeçalhos

Aqui a routing key é **ignorada**. O roteamento usa os **headers** (metadados
chave-valor) que o publisher anexa à mensagem, ex: `{"tipo": "pedido",
"regiao": "ne"}`.

A binding da fila define quais headers quer + um campo **`x-match`**:

- **`x-match = all`** → a fila só recebe se **TODOS** os headers da regra
  baterem (E lógico).
- **`x-match = any`** → basta **UM** bater (OU lógico).

| Mensagem (headers) | Binding | x-match | Recebe? |
|---|---|---|---|
| `{tipo: pedido, regiao: ne}` | `{tipo: pedido}` | all | ✅ |
| `{tipo: pedido, regiao: ne}` | `{tipo: pedido, regiao: sul}` | all | ❌ (regiao difere) |
| `{tipo: pedido, regiao: ne}` | `{tipo: pedido, regiao: sul}` | any | ✅ (tipo bate) |

- **Quando usar:** quando o destino depende de **vários atributos** que não
  cabem bem num endereço hierárquico de texto.
- **Analogia:** triar correspondência por várias etiquetas (formato, região,
  urgência) em vez de um único endereço.

---

## 3. Filas: nomeadas vs anônimas (e por que a "Fila" fica vazia)

Quando, no dashboard, você deixa o campo **Fila** em branco, o RabbitMQ
**gera um nome único** automaticamente — são aqueles `amq.gen-JwltwfGEcy...`
que aparecem nos cards. Ele cria uma **caixa postal descartável e privada**,
que **some quando o subscriber sai**.

Isso muda **completamente** o comportamento:

| Campo "Fila" | O que acontece | Padrão resultante |
|---|---|---|
| **Vazio** → cada subscriber recebe um nome único | cada um tem **caixa própria** → cada um recebe a **própria cópia** de tudo | **Broadcast / Pub-Sub** |
| **Mesmo nome** em vários subscribers (ex: `tarefas`) | uma **caixa compartilhada** → o RabbitMQ **divide** as mensagens entre eles | **Work Queue / Competindo** |

> 💡 Resumo: **fila própria = todos recebem tudo**; **fila compartilhada =
> trabalho dividido**. É a mesma exchange — o que muda é como as filas são
> declaradas.

Propriedades de fila relacionadas:

- **exclusiva** → a fila pertence só a esta conexão; ninguém mais usa e ela some
  quando a conexão fecha.
- **auto-delete** → a fila é apagada quando o **último** consumer se desconecta.
- **durável** → a *definição* da fila sobrevive a um restart do broker (mas as
  mensagens só sobrevivem se também forem persistentes — ver seção 6).

---

## 4. Confirmações: ack, nack, requeue (confiabilidade)

Quando o consumer recebe uma mensagem, o RabbitMQ precisa saber se ela foi
**processada com sucesso**. É isso que garante que mensagens não se percam.

- **ack** ("acknowledge") → *"processei, pode apagar da fila"*. **O RabbitMQ só
  remove a mensagem da fila quando recebe o ack.**
- **auto-ack LIGADO** → considera entregue = processado **no instante do envio**,
  sem esperar confirmação. Rápido, mas **arriscado**: se o consumer travar no
  meio, a mensagem **se perde**.
- **auto-ack DESLIGADO** (ack manual) → o consumer confirma **só depois** de
  processar. Se travar antes, o RabbitMQ percebe (conexão caiu) e **reentrega**
  a mensagem. ✅ **Modo recomendado em produção.**
- **nack / reject** → *"não consegui processar essa"*. Aí entra o **requeue**:
  - **requeue LIGADO** → a mensagem **volta pra fila** pra nova tentativa
    (aparece o marcador **↻ reentrega** no feed).
  - **requeue DESLIGADO** → a mensagem é **descartada** (ou enviada a uma
    *dead-letter queue*, se configurada).

No dashboard, **Prob. nack** faz o consumer "fingir que falhou" com aquela
probabilidade, só pra você ver o nack/requeue ao vivo.

---

## 5. Prefetch (QoS) e "fair dispatch"

Por padrão, num work queue, o RabbitMQ entrega mensagens em rodízio
(*round-robin*) sem olhar se o consumer está ocupado. Resultado: um consumer
lento pode acumular uma pilha enquanto outro fica ocioso.

O **prefetch** (Quality of Service) resolve: **`prefetch = 1`** diz *"não me
mande outra mensagem enquanto eu não confirmar (ack) a atual"*. Assim o trabalho
vai para quem está livre — o chamado **fair dispatch** (distribuição justa).

> No dashboard, combine **Prefetch = 1** com **Proc. (ms) = 800** e 2-3
> subscribers na **mesma fila** para ver isso acontecendo.

---

## 6. Durabilidade e persistência (sobreviver a um restart)

Para uma mensagem **realmente** sobreviver se o RabbitMQ reiniciar, você precisa
dos **três** níveis juntos. Faltou um, perde:

1. **exchange durável** → a definição da exchange sobrevive.
2. **fila durável** → a definição da fila sobrevive.
3. **msg persistente** → a mensagem é gravada **em disco** (não só na RAM).

> Sem persistência, tudo vive só na memória: é mais rápido, mas reiniciar o
> broker apaga tudo que estava nas filas.

---

## 7. Campo a campo do dashboard

### Publisher 📤

| Campo | O que faz |
|---|---|
| **Nome** | rótulo só para você identificar este publisher na tela |
| **Exchange** | nome da exchange onde publicar (`""` = exchange *default*) |
| **Tipo** | `fanout` / `direct` / `topic` / `headers` (ver seção 2) |
| **Routing key(s)** | uma por linha; o publisher **alterna** entre elas a cada mensagem |
| **Modo das routing keys** | `sequência` (round-robin) ou `aleatório` |
| **Headers (JSON)** | *(só no tipo headers)* cabeçalhos anexados à mensagem |
| **Corpo da mensagem** | template; aceita `{seq}` (nº), `{ts}` (hora), `{rand}`, `{uuid}` |
| **Taxa (msg/s)** | quantas mensagens enviar por segundo |
| **Qtd (0 = ∞)** | quantas mensagens no total (`0` = infinito) |
| **Padding (bytes)** | **didático**: enche a mensagem até N bytes, pra demonstrar o efeito do tamanho. Não tem significado, é só "recheio" |
| **exchange durável** | a exchange sobrevive a restart (seção 6) |
| **msg persistente** | a mensagem é gravada em disco (seção 6) |

### Subscriber 📥

| Campo | O que faz |
|---|---|
| **Nome** | rótulo para identificar este subscriber |
| **Fila** | nome da fila; **vazio = fila própria, temporária e única** (seção 3) |
| **Exchange / Tipo** | a qual exchange se ligar e de que tipo (deve combinar com o publisher) |
| **Binding key(s)** | *(direct/topic)* uma por linha; o que esta fila quer receber |
| **Binding headers / x-match** | *(headers)* quais cabeçalhos casar e o modo `all`/`any` (seção 2.4) |
| **Prefetch (QoS)** | quantas mensagens não confirmadas o consumer aceita por vez; `1` = fair dispatch (seção 5). `0` = ilimitado |
| **Proc. (ms)** | **didático**: simula tempo de processamento, pra ver o efeito do prefetch |
| **Prob. nack** | **didático**: probabilidade (0–1) de "fingir falha" e dar nack |
| **auto-ack** | liga/desliga a confirmação automática (seção 4) |
| **requeue no nack** | se ligado, mensagens com nack voltam pra fila (↻); senão, são descartadas |
| **fila durável** | a fila sobrevive a restart (seção 6) |
| **exclusiva** | a fila é privada desta conexão e some quando ela fecha |
| **auto-delete** | a fila é apagada quando o último consumer sai |

---

## 8. Roteiro de experimentos (faça um de cada vez!)

Clique em **"parar tudo"** entre os experimentos pra começar limpo.

1. **Broadcast (fanout).** Cenário *Fanout* → *Iniciar publisher* → adicione
   2-3 subscribers. Todos recebem **tudo**, sempre o mesmo número.
2. **Roteamento (direct).** Cenário *Direct* → um subscriber com bind `error`,
   outro com `info`. Cada um só recebe a chave exata.
3. **Curingas (topic).** Cenário *Topic* → um subscriber com `pedido.*` e outro
   com `#`. Compare os contadores: o do `#` recebe mais (pega tudo).
4. **Work queue.** Cenário *Work Queue* → 3 subscribers na **mesma** fila
   `tarefas`, `prefetch=1`, `proc=800ms`. Os números agora se **dividem**.
   Remova um subscriber e veja a carga se redistribuir.
5. **Headers.** Cenário *Headers* → um subscriber com `x-match=all` e outro com
   `any`. Veja como a regra `{"tipo":"pedido"}` filtra de formas diferentes.
6. **Confiabilidade.** Aumente *Prob. nack* e desligue *requeue*: mensagens são
   descartadas. Ligue *requeue*: aparece o ↻ (reentrega).
7. **Por dentro.** Abra a **Management UI** (porta 15672, `demo`/`demo`) e mostre
   as filas crescendo, os bindings e as taxas de entrega "por dentro".
