# Netivot — Guia de Identidade Visual

## 1. Conceito da Marca
O símbolo do **Netivot** combina a inicial **N** com uma fita contínua de fluxo bidirecional contendo **nós de estado** e **setas de avanço e retorno (LIFO compensation)** — traduzindo visualmente a orquestração durável de sagas declarativas sobre PostgreSQL 16.

## 2. Paleta de Cores
| Cor | Hex | Uso Recomendado |
|---|---|---|
| **Netivot Violet** | `#7C3AED` | Início do gradiente, destaques de compensação/rollback |
| **Netivot Blue** | `#2563EB` | Links, botões primários, referência sutil ao PostgreSQL |
| **Netivot Cyan** | `#06B6D4` | Estados ativos, observabilidade, destaques no dark mode |
| **Netivot Mint** | `#10B981` | Estados concluídos (`COMPLETED_END`), fim do gradiente |
| **Deep Void** | `#0B1017` | Fundo padrão (Admin Console, banners GitHub, slides) |
| **Slate Light** | `#F8FAFC` | Fundo claro (documentação, PDFs, Swagger) |

## 3. Tipografia
- **Display / Logo Wordmark:** `Inter` Bold ou `Plus Jakarta Sans` Bold (caixa alta com tracking leve).
- **UI & Documentação:** `Inter` Regular / Medium.
- **Código, YAML, CEL & Logs:** `JetBrains Mono`.

## 4. Arquivos Incluídos neste Pacote
- `png/netivot-logo-master.png` — Ícone isolado em alta resolução com fundo transparente.
- `png/netivot-icon-{512,256,128,64,32}x*.png` — Ícones redimensionados para GitHub, Helm Chart, Admin Console e avatar.
- `png/favicon.ico` — Favicon multi-resolução pronto para web.
- `png/netivot-lockup-dark.png` — Assinatura horizontal para fundo escuro.
- `png/netivot-lockup-light.png` — Assinatura horizontal para fundo claro.
- `png/netivot-concept-banner.png` — Banner conceitual original.
- `svg/netivot-logo.svg` — Versão vetorial escalável do ícone.
- `svg/netivot-lockup-{dark,light}.svg` — Lockups horizontais vetoriais.
- `tokens/design-tokens.css` — Variáveis CSS prontas para uso.
- `tokens/palette.json` — Paleta em JSON para dashboards e ferramentas de design.
