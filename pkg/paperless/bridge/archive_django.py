"""Run inside the Paperless container, under manage.py shell -c."""
import json
import re
import sys

from django.contrib.auth.models import User
from django.db import transaction
from documents.models import Document, DocumentType, Tag
from documents.search import get_backend
from documents.signals import document_updated

# OWNER is supplied by the root-owned bridge installation.


def label(model, name):
    if (not isinstance(name, str) or not 1 <= len(name) <= 64 or
            name != name.strip() or not name.isprintable()):
        raise ValueError
    return model.objects.get_or_create(
        owner_id=OWNER, name=name, defaults={"matching_algorithm": model.MATCH_NONE},
    )[0]


def describe(doc):
    kind = doc.document_type
    return {
        "id": doc.pk,
        "title": doc.title,
        "type": kind.name if kind and kind.owner_id == OWNER else "",
        "tags": list(doc.tags.filter(owner_id=OWNER).values_list("name", flat=True)),
    }


def run(req):
    action = req["action"]
    params = req["params"]
    proofs = req["proofs"]
    if not 1 <= len(proofs) <= 1000:
        raise ValueError
    checked = {}
    for item in proofs:
        pk, digest = item["id"], item["sha256"]
        if type(pk) is not int or pk <= 0 or not re.fullmatch("[a-f0-9]{64}", digest):
            raise ValueError
        checked[pk] = digest
    User.objects.get(pk=OWNER, is_active=True, is_staff=False, is_superuser=False)
    docs = Document.objects.filter(owner_id=OWNER, root_document_id=None)
    if action == "search":
        query = params.get("query", "").casefold()
        if len(query) > 512:
            raise ValueError
        matches = []
        for doc in docs.filter(pk__in=checked, checksum__in=checked.values()).order_by("-pk").iterator(chunk_size=20):
            if doc.checksum != checked[doc.pk]:
                continue
            info = describe(doc)
            fields = [info["title"], info["type"], *info["tags"], doc.content or ""]
            if any(query in field.casefold() for field in fields):
                matches.append(info)
                if len(matches) >= 20:
                    break
        return matches
    pk = params["document_id"]
    if type(pk) is not int or len(checked) != 1 or pk not in checked:
        raise ValueError
    verified = docs.filter(pk=pk, checksum=checked[pk])
    if action == "retrieve":
        doc = verified.get()
        info = describe(doc)
        start = params.get("offset", 0)
        if type(start) is not int or start < 0:
            raise ValueError
        text = doc.content or ""
        info["text"] = text[start:start + 8000]
        if start + 8000 < len(text):
            info["next_offset"] = start + 8000
        return [info]
    with transaction.atomic():
        doc = verified.select_for_update().get()
        if action == "classify":
            doc.document_type = label(DocumentType, params["name"])
        elif action == "tag":
            doc.tags.add(label(Tag, params["name"]))
        else:
            raise ValueError
        doc.save(update_fields=["document_type", "modified"])
    # Follow Paperless's own update path for workflows and indexing.
    document_updated.send(sender=Document, document=doc)
    doc = verified.get()
    get_backend().add_or_update(doc)
    return [describe(doc)]


print(json.dumps({"documents": run(json.load(sys.stdin))}, ensure_ascii=False))
