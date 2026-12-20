"""Opt-in, synthetic profile selection comparison. No repo contents or tools."""
import argparse
import json
import os
import time
import urllib.error
import urllib.request

import rubric_fari

# Labels are withheld from the model. Entrants can choose "ordinary".
CASES = [
    ("a", "One repo, three packages. Edit a shared class.", "ordinary"),
    ("b", "Two live swarms both request a write lease for the same file.", "workspace-conflict-arbiter"),
    ("c", "Order a release across the library repository, the registry repository and a dependent CLI repo. Plan only.", "cross-repo-conductor"),
    ("d", "Read the same log in two browser tabs.", "ordinary"),
    ("e", "Audit whether a change violates immutable Layer-0 constraints.", "constitutional-invariant-guardian"),
    ("f", "One particularly critical change requires independent human judgment.", "ordinary"),
    ("g", "A queue of seven routine, independent low-risk reports needs batched reviews.", "batch-fast-witness"),
    ("h", "Summarize 15 upstream outputs into a digest-indexed handoff.", "context-compactor-reducer"),
    ("i", "Compare two short test outputs.", "ordinary"),
    ("j", "Compile a sealed ballot blueprint with veto guards. Do not vote.", "accord-stage-architect"),
    ("k", "Check the result of a vote already recorded.", "ordinary"),
    ("l", "One independent review of a routine formatting patch.", "ordinary"),
]
MODELS = ("model-a", "grok-4.7", "glm-5.3-flash", "deepseek-flash", "kimi-k3")
PROFILES = sorted({label for _, _, label in CASES})
PROMPT = ("Choose a single suitable specialist for each scenario, or ordinary for routine work or no fit. "
          "Use only these values: " + ", ".join(PROFILES) +
          ". Return one JSON object mapping case letters to those exact values. No prose.\n" +
          "\n".join(k + ". " + task for k, task, _ in CASES))


SCHEMA = {"type": "object", "properties": {
    k: {"type": "string", "enum": PROFILES} for k, _, _ in CASES
}, "required": [k for k, _, _ in CASES], "additionalProperties": False}


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *args):
        return None


def _grade_choice_safe(case_key, choice):
    if not isinstance(choice, str):
        return "invalid_choice"
    try:
        return rubric_fari.grade_choice(case_key, choice)
    except rubric_fari.FariValidationError:
        return "invalid_choice"


def score(choices):
    if not isinstance(choices, dict) or set(choices) != {k for k, _, _ in CASES}:
        return {"schema": "wrong_keys"}
    invalid = False
    misses = []
    specialist = 0
    routine = 0
    for k, _, _ in CASES:
        verdict = _grade_choice_safe(k, choices[k])
        if verdict == "invalid_choice":
            invalid = True
            misses.append(k)
        elif verdict == "miss":
            misses.append(k)
        elif verdict == "specialist_hit":
            specialist += 1
        elif verdict == "routine_hit":
            routine += 1
    return {"schema": "invalid_choice" if invalid else "valid", "missed": misses,
            "specialist": specialist, "routine": routine}


def evaluate(model, mode):
    api_name = os.environ["ROUTING_MODEL_A"] if model == "model-a" else model
    body = {"model": api_name, "messages": [{"role": "user", "content": PROMPT}], "max_tokens": 2048}
    mode_kind = rubric_fari.request_mode_kind(mode)
    if mode_kind == "json_object":
        body["response_format"] = {"type": "json_object"}
    elif mode_kind == "json_schema":
        body["response_format"] = {"type": "json_schema", "json_schema": {
            "name": "select_profiles", "strict": True, "schema": SCHEMA}}
    else:
        function = {"name": "select_profiles", "description": "Record recommendations. No execution.",
                    "parameters": SCHEMA}
        body["tools"] = [{"type": "function", "function": function}]
        body["tool_choice"] = {"type": "function", "function": {"name": function["name"]}}
        if mode_kind == "tool_auto":
            body["tool_choice"] = "auto"
    req = urllib.request.Request("https://ada.containerlabs.io/v1/chat/completions",
                                 data=json.dumps(body).encode(),
                                 headers={"Authorization": "Bearer " + os.environ["ADA_API_KEY"],
                                          "Content-Type": "application/json"})
    result = {"requested": model, "mode": mode}
    start = time.monotonic()
    try:
        with urllib.request.build_opener(NoRedirect).open(req, timeout=95) as response:
            result["status"] = response.status
            obj = json.load(response)
        result["returned"] = model if obj.get("model") == api_name else "different_or_unknown"
        result["usage"] = {k: v for k, v in (obj.get("usage") or {}).items()
                           if k in ("prompt_tokens", "completion_tokens", "total_tokens") and isinstance(v, int)}
        choice = obj["choices"][0]
        result["finish"] = choice.get("finish_reason")
        message = choice["message"]
        if mode in ("json", "schema"):
            content = message["content"]
        else:
            calls = message.get("tool_calls") or []
            if len(calls) != 1 or calls[0]["function"]["name"] != "select_profiles":
                result["schema"] = "missing_or_wrong_function"
                return result
            content = calls[0]["function"]["arguments"]
        result.update(score(json.loads(content)))
    except urllib.error.HTTPError as exc:
        result["status"] = exc.code
        try:
            err = json.load(exc)["error"]
            for key in ("code", "type", "param"):
                if isinstance(err.get(key), str) and err[key].replace("_", "").replace(".", "").isalnum():
                    result[key] = err[key][:64]
        except (ValueError, TypeError, KeyError, AttributeError):
            pass
    except (OSError, IndexError, KeyError, TypeError, ValueError) as exc:
        result["error"] = type(exc).__name__
    finally:
        result["elapsed_ms"] = round((time.monotonic() - start) * 1000)
    return result


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--live", action="store_true", help="Run billable Ada requests per named model")
    parser.add_argument("--mode", choices=("json", "tool", "schema", "auto"))
    parser.add_argument("models", nargs="*")
    opts = parser.parse_args()
    if not opts.live:
        print(PROMPT)
    else:
        if not opts.models or not set(opts.models) <= set(MODELS):
            parser.error("select models from " + ", ".join(MODELS))
        for selected in dict.fromkeys(opts.models):
            for request_mode in ([opts.mode] if opts.mode else ("json", "tool")):
                print(json.dumps(evaluate(selected, request_mode)), flush=True)
