// Copyright 2025 The Ray Authors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//  http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#pragma once

#include <cstdint>
#include <string>

#include "ray/common/status.h"

namespace ray::gcs {

/// Default Azure Instance Metadata Service (IMDS) endpoint used to acquire
/// managed-identity access tokens. It is a non-routable link-local address that
/// is only reachable from inside an Azure VM / AKS node, and is served over
/// plain HTTP.
inline constexpr char kDefaultEntraImdsHost[] = "169.254.169.254";
inline constexpr int kDefaultEntraImdsPort = 80;
inline constexpr char kDefaultEntraImdsPath[] =
    "/metadata/identity/oauth2/token?api-version=2018-02-01";
/// The resource (audience) that Azure Cache for Redis / Azure Managed Redis
/// expects when authenticating with Microsoft Entra ID.
inline constexpr char kDefaultEntraResource[] = "https://redis.azure.com";

/// Configuration for acquiring Microsoft Entra ID access tokens for Redis.
struct RedisEntraTokenProviderConfig {
  /// Optional client (application) id of a user-assigned managed identity. When
  /// empty, the system-assigned managed identity is used.
  std::string client_id;
  /// The resource/audience to request the token for. Defaults to
  /// `kDefaultEntraResource`.
  std::string resource = kDefaultEntraResource;
  /// Optional explicit Redis ACL username to send with `AUTH`. When empty, the
  /// `oid` (object id) claim of the access token is used, which is what Azure
  /// Cache for Redis expects for managed-identity authentication.
  std::string username_override;
  /// IMDS endpoint, overridable mainly for testing.
  std::string imds_host = kDefaultEntraImdsHost;
  int imds_port = kDefaultEntraImdsPort;
  std::string imds_path = kDefaultEntraImdsPath;
  /// Timeout for the token HTTP request.
  int64_t request_timeout_ms = 5000;
};

/// A single Microsoft Entra ID access token together with the metadata needed to
/// authenticate to Redis.
struct EntraToken {
  /// The OAuth access token. Used as the Redis `AUTH` password.
  std::string access_token;
  /// The Redis `AUTH` username (the identity's object id, or the configured
  /// override).
  std::string username;
  /// Absolute expiry time as a Unix timestamp in seconds.
  int64_t expiry_unix_s = 0;
};

/// Fetches Microsoft Entra ID access tokens from the Azure IMDS managed-identity
/// endpoint so they can be used as Redis credentials.
///
/// This class is stateless apart from its configuration; each `FetchToken` call
/// performs a fresh HTTP request. It is safe to call from a single thread; the
/// caller (RedisContext) drives refresh from its io_service thread.
class RedisEntraTokenProvider {
 public:
  explicit RedisEntraTokenProvider(RedisEntraTokenProviderConfig config);
  virtual ~RedisEntraTokenProvider() = default;

  /// Fetches a fresh access token from the IMDS endpoint.
  ///
  /// \param[out] token Populated with the token, username and expiry on success.
  /// \return Status::OK on success, otherwise a RedisError describing the
  ///         failure.
  virtual Status FetchToken(EntraToken *token);

  const RedisEntraTokenProviderConfig &config() const { return config_; }

 protected:
  /// Performs the raw IMDS HTTP GET and returns the JSON response body. Virtual
  /// so tests can inject a fake response without network access.
  virtual Status FetchTokenResponse(std::string *response_body);

 private:
  RedisEntraTokenProviderConfig config_;
};

/// Parses an IMDS token-endpoint JSON response body, extracting the access token
/// and absolute expiry. Exposed for testing.
Status ParseImdsTokenResponse(const std::string &response_body,
                              std::string *access_token,
                              int64_t *expiry_unix_s);

/// Extracts the `oid` (object id) claim from a JWT access token without
/// verifying its signature. Exposed for testing.
Status ExtractOidFromJwt(const std::string &jwt, std::string *oid);

}  // namespace ray::gcs
