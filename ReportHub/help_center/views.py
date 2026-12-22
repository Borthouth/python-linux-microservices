import logging

from django.core.exceptions import PermissionDenied
from django.shortcuts import render

from help_center.guides import search_guides, suggest_guides
from reports.ollama import OllamaUnavailable


logger = logging.getLogger(__name__)


def render_help(request, template, get_access):
    guides, can_ask_ai = get_access()
    query = (request.POST if request.method == "POST" else request.GET).get("q", "").strip()
    error = ""
    suggested = None
    if len(query) > 200:
        error = "Search must be 200 characters or fewer."
        query = ""
    results = search_guides(guides, query)
    if request.method == "POST":
        if not can_ask_ai:
            raise PermissionDenied
        if not query and not error:
            error = "Enter a search or question to use AI."
        elif not error:
            try:
                suggested = suggest_guides(query, guides)
            except (OllamaUnavailable, ValueError) as exc:
                logger.warning("Help AI could not suggest guides (%s).", type(exc).__name__)
                error = "Help AI is unavailable or returned an invalid response. Try searching the guides instead."
            guides, can_ask_ai = get_access()
            if not can_ask_ai:
                raise PermissionDenied
            permitted = {guide.key for guide in guides}
            if suggested is not None and any(guide.key not in permitted for guide in suggested):
                raise PermissionDenied
            results = search_guides(guides, query)
    return render(request, template, {
        "guides": results, "query": query,
        "suggested": suggested, "error": error, "can_ask_ai": can_ask_ai,
    })
