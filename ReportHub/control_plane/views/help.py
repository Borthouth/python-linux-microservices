from django.contrib.auth.decorators import login_required
from django.http import Http404
from django.views.decorators.cache import never_cache
from django.views.decorators.http import require_http_methods

from help_center.access import control_guides
from help_center.views import render_help
from control_plane.models import ControlPlaneUser


@login_required
@never_cache
@require_http_methods(["GET", "POST"])
def help_view(request):
    def get_access():
        if not ControlPlaneUser.objects.filter(
            auth_user_id=request.user.pk, auth_user__is_active=True,
            is_active=True, archived_at__isnull=True,
        ).exists() or hasattr(request.user, "operations_account"):
            raise Http404
        guides = control_guides(request.user)
        return guides, bool(guides)

    return render_help(request, "control_plane/help.html", get_access)
