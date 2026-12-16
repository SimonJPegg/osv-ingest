from django.urls import path

from policies import views

urlpatterns = [
    path(
        "packages/pypi/<str:name>/<str:version>/",
        views.package_policy,
        name="policy-package",
    ),
    path("packages/", views.packages_policy, name="policy-packages"),
    path("advisories/<str:osv_id>/", views.advisory_policy, name="policy-advisory"),
]
