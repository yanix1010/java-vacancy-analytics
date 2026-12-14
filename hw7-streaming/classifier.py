import re
import html
from functools import lru_cache

import pymorphy3

morph = pymorphy3.MorphAnalyzer()

@lru_cache(maxsize=50000)
def lemma(word):
    return morph.parse(word)[0].normal_form

def normalize(text):
    text = html.unescape(text or "")
    text = re.sub(r"<[^>]+>", " ", text)
    text = text.lower().replace("ё", "е")
    words = re.findall(r"[a-zа-я0-9]+", text)

    return " ".join(
        lemma(word) if re.fullmatch(r"[а-я]+", word)
        else word
        for word in words
    )

GRADE_PATTERNS = {
    "lead": r"\b(lead|teamlead|techlead|тимлид|техлид|ведущий)\b",
    "senior": r"\b(senior|сеньор|сениор|старший|sr)\b",
    "middle": r"\b(middle|мидл|миддл|mid)\b",
    "junior": r"\b(junior|джун|джуниор|младший|стажер|стажировка|ученик|jr)\b"
}

FORMAT_PATTERNS = {
    "гибрид": r"\b(гибрид|гибридный|hybrid)\b",
    "удалённо": r"\b(удаленн[а-я]*|удаленка|удалить|remote|дистанционно|дистанционный)\b",
    "офис": r"\b(офис|офисный|onsite|on site)\b"
}

def classify_grade(name, description):
    for text in (normalize(name), normalize(description)):
        for grade, pattern in GRADE_PATTERNS.items():
            if re.search(pattern, text):
                return grade

    return "unknown"

def classify_format(name, description):
    raw = html.unescape(name + " " + description)
    raw = re.sub(r"<[^>]+>", " ", raw)
    raw = raw.lower().replace("ё", "е")
    text = raw + " " + normalize(raw)

    for work_format, pattern in FORMAT_PATTERNS.items():
        if re.search(pattern, text):
            return work_format

    return "не указано"

def classify(name, description):
    return (
        classify_grade(name, description),
        classify_format(name, description)
    )
