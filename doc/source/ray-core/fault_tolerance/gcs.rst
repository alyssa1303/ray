.. _fault-tolerance-gcs:

GCS Fault Tolerance
===================

The Global Control Service, or GCS, manages cluster-level metadata.
It also provides a handful of cluster-level operations including :ref:`actor <ray-remote-classes>`, :ref:`placement groups <ray-placement-group-doc-ref>` and node management.
By default, the GCS isn't fault tolerant because it stores all data in memory. If it fails, the entire Ray cluster fails.
To enable GCS fault tolerance, you need a highly available Redis instance, known as HA Redis.
Then, when the GCS restarts, it loads all the data from the Redis instance and resumes regular functions.

During the recovery period, the following functions aren't available:

- Actor creation, deletion and reconstruction.
- Placement group creation, deletion and reconstruction.
- Resource management.
- Worker node registration.
- Worker process creation.

However, running Ray tasks and actors remain alive, and any existing objects stay available.

Setting up Redis
----------------

.. tab-set::

    .. tab-item:: KubeRay (officially supported)

        If you are using :ref:`KubeRay <kuberay-index>`, refer to :ref:`KubeRay docs on GCS Fault Tolerance <kuberay-gcs-ft>`.

    .. tab-item:: ray start

        If you are using :ref:`ray start <ray-start-doc>` to start the Ray head node,
        set the OS environment ``RAY_REDIS_ADDRESS`` to
        the Redis address, and supply the ``--redis-password`` flag with the password when calling ``ray start``:

        .. code-block:: shell

          RAY_REDIS_ADDRESS=redis_ip:port ray start --head --redis-password PASSWORD --redis-username default

    .. tab-item:: ray up

        If you are using :ref:`ray up <ray-up-doc>` to start the Ray cluster, change :ref:`head_start_ray_commands <cluster-configuration-head-start-ray-commands>` field to add ``RAY_REDIS_ADDRESS`` and ``--redis-password`` to the ``ray start`` command:

        .. code-block:: yaml

          head_start_ray_commands:
            - ray stop
            - ulimit -n 65536; RAY_REDIS_ADDRESS=redis_ip:port ray start --head --redis-password PASSWORD --redis-username default --port=6379 --object-manager-port=8076 --autoscaling-config=~/ray_bootstrap_config.yaml --dashboard-host=0.0.0.0


After you back the GCS with Redis, it recovers its state from Redis when it restarts.

Authenticating to Redis with Microsoft Entra ID
-----------------------------------------------

In addition to a static password (or Redis ACL username and password), the GCS can
authenticate to Redis using `Microsoft Entra ID <https://learn.microsoft.com/azure/azure-cache-for-redis/cache-azure-active-directory-for-authentication>`_
(formerly Azure AD) when running on Azure, for example with `Azure Cache for Redis
<https://learn.microsoft.com/azure/azure-cache-for-redis/>`_ or Azure Managed Redis.
Unlike a password, Entra authentication uses a short-lived OAuth access token that the
GCS acquires from the `Azure Instance Metadata Service (IMDS) <https://learn.microsoft.com/azure/virtual-machines/instance-metadata-service>`_
managed-identity endpoint. The GCS automatically refreshes the token and re-authenticates
the live connection before the token expires.

Enable it by setting the following environment variables on the Ray head node (the GCS
process inherits them):

.. list-table::
   :header-rows: 1

   * - Environment variable
     - Description
   * - ``RAY_REDIS_ENTRA_AUTH_ENABLED``
     - Set to ``true`` to enable Entra authentication. ``RAY_REDIS_PASSWORD`` is then ignored.
   * - ``RAY_REDIS_ENTRA_CLIENT_ID``
     - Optional. Client (application) id of a user-assigned managed identity. Leave unset to use the system-assigned managed identity.
   * - ``RAY_REDIS_ENTRA_USERNAME``
     - Optional. Explicit Redis ACL username. Leave unset to derive it from the access token's ``oid`` (object id) claim, which is what Azure Cache for Redis expects.
   * - ``RAY_REDIS_ENTRA_RESOURCE``
     - Optional. Resource/audience for the access token. Defaults to ``https://redis.azure.com``.

For example, with ``ray start`` and a system-assigned managed identity:

.. code-block:: shell

  RAY_REDIS_ADDRESS=redis_ip:port \
  RAY_REDIS_ENTRA_AUTH_ENABLED=true \
  ray start --head --redis-enable-ssl

The managed identity must be granted a Redis data-access policy (for example, the
``Data Owner`` access policy) on the target cache.

.. note::

  Entra authentication requires the GCS to reach the Azure IMDS endpoint
  (``169.254.169.254``), so the head node must run on an Azure VM or AKS node with a
  managed identity assigned.

While the GCS recovers, each raylet tries to reconnect to it.
If a raylet can't reconnect for more than 60 seconds, that raylet exits and the corresponding node fails.
Set this timeout threshold with the OS environment variable ``RAY_gcs_rpc_server_reconnect_timeout_s``.

If the GCS IP address might change after restarts, use a qualified domain name
and pass it to all raylets at start time. Each raylet resolves the domain name and connects to
the correct GCS. You need to ensure that at any time, only one GCS is alive.

.. note::

  GCS fault tolerance with external Redis is officially supported
  only if you are using :ref:`KubeRay <kuberay-index>` for :ref:`Ray serve fault tolerance <serve-e2e-ft>`.
  For other cases, you can use it at your own risk and
  you need to implement additional mechanisms to detect the failure of GCS or the head node
  and restart it.

.. note::

  You can also enable GCS fault tolerance when running Ray on `Anyscale <https://www.anyscale.com/>`_. See the Anyscale `documentation <https://docs.anyscale.com/platform/services/head-node-ft/>`_ for instructions.
