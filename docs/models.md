# Models

The language model plans the work and explains the results; it never computes the numbers. Any model with good tool
use works. Models are plugins like everything else: you can add them in the UI, from the CLI or in `tsh.yaml`, and they
take effect without a restart.

## Providers

| Group | Provider | Sign-in |
|---|---|---|
| Model labs | Anthropic Claude (native API: adaptive thinking, tool use, prompt caching) | API key, or this machine's credentials (`ANTHROPIC_API_KEY`) |
| | OpenAI, Google Gemini, Mistral, xAI, DeepSeek | API key |
| Cloud platforms | Azure OpenAI / AI Foundry | API key or Entra ID |
| | Google Vertex AI | Application default credentials |
| | Databricks Model Serving | Databricks token |
| Routers and fast inference | OpenRouter, Groq, Cerebras, Together, Fireworks | API key |
| | LiteLLM proxy (Bedrock, Vertex, Cohere and many more behind one key) | The proxy's key |
| Self-hosted | Ollama, vLLM / TGI / SGLang, LM Studio | None by default |
| | Custom: any endpoint that speaks the OpenAI chat-completions protocol | Optional key |

The Claude adapter needs the optional SDK (`uv sync --extra anthropic`). Vertex AI uses `google-auth` (the `gcp`
extra), and Entra ID sign-in for Azure uses `azure-identity` (the `azure` extra).

## Add a model in the UI

1. Open **Settings → Models** and choose a provider tile.
2. Fill in the form. Key fields are secret: they are saved to `.tsh/secrets.env` and never shown again.
3. Press **Test**. It sends one short prompt and fetches the endpoint's model list, and reports the latency and tokens
   per second.
4. Save. The model works at once.

## Add a model from the CLI

```bash
tsh llm providers                                   # everything you can add
tsh llm add claude -p anthropic -s effort=high      # asks for the key without showing it, or use --key-env NAME
tsh llm add local -p ollama -s model=qwen3:14b --default
tsh llm test claude
tsh llm list
tsh llm remove local
```

## A model per task

Agents ask for a task class rather than a specific model; for example, the copilot uses `model: task:reasoning`. The
router maps each task class to a model:

| Task class | Used for |
|---|---|
| `default` | Anything without a more specific class |
| `reasoning` | Planning, tool use and answers |
| `extract` | Pulling structured fields out of text and documents |
| `narrate` | Writing summaries and reports |

To pin a model to a task:

- **In the UI:** in the *Routing* section of **Settings → Models**.
- **From the CLI:**

  ```bash
  tsh llm pin '*' claude              # every task
  tsh llm pin extract groq_fast       # one task
  ```

Each task has an ordered list of models, and the first usable one wins. If a model has no key or is unreachable, its
tasks fall back to the next one. `list_model_routes` shows the current mapping and how often each model was used.

## In `tsh.yaml`

The same settings can be written as code. OpenAI-compatible providers go under `llm.openai`, and Claude goes under
`llm.anthropic`:

```yaml
patch:
  - id: llm.anthropic
    config:
      providers:
        claude: {api_key: "${env:ANTHROPIC_API_KEY}", model: claude-opus-5-5, effort: high}
  - id: llm.openai
    config:
      providers:
        local: {base_url: "http://localhost:11434/v1", api_key: "ollama", model: "qwen3:14b"}
  - id: llm.core
    config:
      pins: {"*": claude, extract: local}
```

The default config also defines two OpenAI-compatible routes that read environment variables:

- `deepseek` uses `DEEPSEEK_API_KEY`.
- `gateway` uses `LLM_GATEWAY_BASE_URL`, `LLM_GATEWAY_API_KEY` and `LLM_GATEWAY_MODEL`, for a company gateway such as
  LiteLLM or Portkey.

## Without a model

Playbooks (`tsh run weekly-forecast`), direct tool calls (`tsh call forecast …`) and scheduled playbook or tool jobs do
not use a model at all. The test suite uses a scripted adapter that replays fixed tool calls.

## Adding a provider in a plugin

The provider tiles come from a catalog, so a plugin can add one with `register_llm_provider({...})`. The new tile gets
its form, test button and routing like the built-in ones. See [Write a plugin](cookbook/writing-a-plugin.md).
