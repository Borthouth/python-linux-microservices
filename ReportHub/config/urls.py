from django.urls import path, include

urlpatterns = [
    path('control-plane/', include('control_plane.urls')),
    path('operations/', include('operations_plane.urls')),
    path('reports/', include('reports.urls')),
]