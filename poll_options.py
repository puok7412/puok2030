"""Additive poll configuration and rendering. No I/O, recounts or migrations."""

import unicodedata


KEYS = ("like", "dislike", "option2", "option3", "option4", "option5")
MAX_OPTIONS = 6
MAX_NEW_OPTION_TEXT = 25


def validate(config):
    if not isinstance(config, dict) or not {"options", "percentages"} <= set(config):
        raise ValueError("Invalid poll configuration")
    if set(config) - {"options", "percentages", "display_mode", "result_mode"}:
        raise ValueError("Invalid poll configuration")
    options = config["options"]
    if not isinstance(options, list) or not 2 <= len(options) <= MAX_OPTIONS:
        raise ValueError("Choose 2â€“6 options")
    if type(config["percentages"]) is not bool:
        raise ValueError("Invalid percentage setting")
    if config.get("display_mode", "both") not in ("emoji", "text", "both"):
        raise ValueError("Invalid option display mode")
    if config.get("result_mode") not in (None, "counts", "percentages", "both", "none"):
        raise ValueError("Invalid result display mode")
    for option in options:
        if not isinstance(option, dict) or set(option) != {"emoji", "text"}:
            raise ValueError("Invalid option")
        emoji, text = option["emoji"], option["text"]
        if not isinstance(emoji, str) or not emoji.strip() or len(emoji) > 16:
            raise ValueError("Invalid symbol")
        if not isinstance(text, str) or len(text) > 48:
            raise ValueError("Option text must be at most 48 characters")
        if any(
            unicodedata.category(c).startswith("C")
            for c in text + emoji
            if c != "\u200d"
        ):
            raise ValueError("Control characters are not allowed")
    return config


def parse(text, percentages=False):
    """One message, one option per line: symbol | optional label."""
    options = []
    for line in text.strip().splitlines():
        emoji, separator, label = line.strip().partition("|")
        options.append(
            {"emoji": emoji.strip(), "text": label.strip() if separator else ""}
        )
    return validate({"options": options, "percentages": percentages})


def configuration(record, pair):
    custom = record.get("poll")
    if custom is not None:
        return validate(custom)
    return {
        "options": [{"emoji": symbol, "text": ""} for symbol in pair],
        "percentages": False,
    }


def counts(record, config):
    values = [record.get(key, 0) for key in KEYS[: len(config["options"])]]
    if any(type(value) is not int or value < 0 for value in values):
        raise ValueError("Invalid poll counts; refusing to recount")
    return values


def labels(record, config, *, enhanced=False):
    values = counts(record, config)
    total = sum(values)
    result_mode = config.get("result_mode")
    if result_mode is None:
        result_mode = "both" if config["percentages"] else "counts"
    display_mode = config.get("display_mode", "both")
    labels_out = []
    for option, value in zip(config["options"], values):
        emoji = option["emoji"] if display_mode in ("emoji", "both") else ""
        text = option["text"] if display_mode in ("text", "both") else ""
        option_label = f"{emoji} {text}".strip()
        metrics = []
        if result_mode in ("counts", "both"):
            metrics.append(str(value))
        if result_mode in ("percentages", "both"):
            percent = value / total if total else 0
            metrics.append(f"{percent:.0%}")
        metric_label = " ".join(metrics)

        # Keep the symbol first and compact statistics ahead of optional text.
        # This preserves the useful portion within Telegram's inline-button limit.
        # Traditional and enhanced differ only by the participant total placed
        # in the post body. Keep button text identical and separator-free.
        label = " ".join(part for part in (emoji, metric_label, text) if part)
        labels_out.append(label or option_label or str(value))
    return labels_out

def select(record, uid, action):
    """Mutate a validated ledger atomically, preserving unexplained legacy totals.

    Same choice is a no-op; legacy withdrawals were never supported. Unknown
    legacy selections or impossible decrements block that change, never reset it.
    """
    voters = record["voters"]
    previous = voters.get(uid, voters.get(str(uid)))
    if previous == action:
        return False
    if previous is not None:
        if (
            previous not in KEYS
            or type(record.get(previous)) is not int
            or record[previous] < 1
        ):
            raise ValueError("Cannot safely change the stored selection")
        record[previous] -= 1
        versions = record.setdefault("voter_versions", {})
        version = versions.get(uid, versions.get(str(uid), 0))
        if type(version) is not int or version < 0:
            raise ValueError("Invalid stored selection revision")
        versions.pop(str(uid), None)
        versions[uid] = version + 1
    record[action] = record.get(action, 0) + 1
    voters.pop(str(uid), None)
    voters[uid] = action
    return True


