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

#include "ray/gcs/store_client/redis_entra_token_provider.h"

#include <boost/asio/connect.hpp>
#include <boost/asio/ip/tcp.hpp>
#include <boost/beast/core.hpp>
#include <boost/beast/http.hpp>
#include <boost/beast/version.hpp>
#include <cctype>
#include <chrono>
#include <string>
#include <vector>

#include "absl/strings/str_cat.h"
#include "absl/strings/str_split.h"
#include "nlohmann/json.hpp"
#include "ray/util/logging.h"

namespace ray::gcs {

namespace {

namespace beast = boost::beast;
namespace http = beast::http;
namespace net = boost::asio;
using tcp = net::ip::tcp;

// Percent-encodes the characters in `value` that are not allowed unescaped in a
// URL query component. Keeps the implementation dependency-free and small; only
// the characters we actually emit (resource URLs, client ids) need handling.
std::string UrlEncode(const std::string &value) {
  static const char kHex[] = "0123456789ABCDEF";
  std::string out;
  out.reserve(value.size());
  for (unsigned char c : value) {
    if (std::isalnum(c) || c == '-' || c == '_' || c == '.' || c == '~') {
      out.push_back(static_cast<char>(c));
    } else {
      out.push_back('%');
      out.push_back(kHex[c >> 4]);
      out.push_back(kHex[c & 0x0F]);
    }
  }
  return out;
}

// Decodes a base64url-encoded string (no padding required), as used in JWT
// segments. Returns false if the input contains invalid characters.
bool Base64UrlDecode(const std::string &input, std::string *output) {
  static constexpr char kPadChar = '=';
  auto decode_char = [](char c) -> int {
    if (c >= 'A' && c <= 'Z') return c - 'A';
    if (c >= 'a' && c <= 'z') return c - 'a' + 26;
    if (c >= '0' && c <= '9') return c - '0' + 52;
    if (c == '-') return 62;
    if (c == '_') return 63;
    return -1;
  };
  output->clear();
  int val = 0;
  int bits = 0;
  for (char c : input) {
    if (c == kPadChar) {
      break;
    }
    int decoded = decode_char(c);
    if (decoded < 0) {
      return false;
    }
    val = (val << 6) | decoded;
    bits += 6;
    if (bits >= 8) {
      bits -= 8;
      output->push_back(static_cast<char>((val >> bits) & 0xFF));
    }
  }
  return true;
}

}  // namespace

Status ParseImdsTokenResponse(const std::string &response_body,
                              std::string *access_token,
                              int64_t *expiry_unix_s) {
  nlohmann::json json;
  try {
    json = nlohmann::json::parse(response_body);
  } catch (const std::exception &e) {
    return Status::RedisError(
        absl::StrCat("Failed to parse Entra IMDS token response as JSON: ", e.what()));
  }

  if (!json.contains("access_token") || !json["access_token"].is_string()) {
    return Status::RedisError(
        "Entra IMDS token response missing string field 'access_token'.");
  }
  *access_token = json["access_token"].get<std::string>();
  if (access_token->empty()) {
    return Status::RedisError("Entra IMDS token response contained an empty token.");
  }

  // IMDS returns numeric values as JSON strings. Prefer the absolute `expires_on`
  // (Unix seconds); fall back to relative `expires_in` (seconds from now).
  auto parse_int_field = [&json](const char *key, int64_t *out) -> bool {
    if (!json.contains(key)) {
      return false;
    }
    try {
      if (json[key].is_string()) {
        *out = std::stoll(json[key].get<std::string>());
      } else if (json[key].is_number()) {
        *out = json[key].get<int64_t>();
      } else {
        return false;
      }
    } catch (const std::exception &) {
      return false;
    }
    return true;
  };

  int64_t expires_on = 0;
  if (parse_int_field("expires_on", &expires_on) && expires_on > 0) {
    *expiry_unix_s = expires_on;
    return Status::OK();
  }

  int64_t expires_in = 0;
  if (parse_int_field("expires_in", &expires_in) && expires_in > 0) {
    const int64_t now = std::chrono::duration_cast<std::chrono::seconds>(
                            std::chrono::system_clock::now().time_since_epoch())
                            .count();
    *expiry_unix_s = now + expires_in;
    return Status::OK();
  }

  return Status::RedisError(
      "Entra IMDS token response missing 'expires_on'/'expires_in' fields.");
}

Status ExtractOidFromJwt(const std::string &jwt, std::string *oid) {
  std::vector<std::string> segments = absl::StrSplit(jwt, '.');
  if (segments.size() < 2) {
    return Status::RedisError("Entra access token is not a well-formed JWT.");
  }
  std::string payload;
  if (!Base64UrlDecode(segments[1], &payload)) {
    return Status::RedisError("Failed to base64url-decode Entra access token payload.");
  }
  try {
    nlohmann::json json = nlohmann::json::parse(payload);
    if (!json.contains("oid") || !json["oid"].is_string()) {
      return Status::RedisError(
          "Entra access token does not contain an 'oid' claim; set the Redis "
          "username explicitly via RAY_REDIS_ENTRA_USERNAME.");
    }
    *oid = json["oid"].get<std::string>();
  } catch (const std::exception &e) {
    return Status::RedisError(
        absl::StrCat("Failed to parse Entra access token payload as JSON: ", e.what()));
  }
  if (oid->empty()) {
    return Status::RedisError("Entra access token contained an empty 'oid' claim.");
  }
  return Status::OK();
}

RedisEntraTokenProvider::RedisEntraTokenProvider(RedisEntraTokenProviderConfig config)
    : config_(std::move(config)) {
  if (config_.resource.empty()) {
    config_.resource = kDefaultEntraResource;
  }
  if (config_.imds_host.empty()) {
    config_.imds_host = kDefaultEntraImdsHost;
  }
  if (config_.imds_port <= 0) {
    config_.imds_port = kDefaultEntraImdsPort;
  }
  if (config_.imds_path.empty()) {
    config_.imds_path = kDefaultEntraImdsPath;
  }
}

Status RedisEntraTokenProvider::FetchTokenResponse(std::string *response_body) {
  std::string target =
      absl::StrCat(config_.imds_path, "&resource=", UrlEncode(config_.resource));
  if (!config_.client_id.empty()) {
    absl::StrAppend(&target, "&client_id=", UrlEncode(config_.client_id));
  }

  try {
    net::io_context ioc;
    tcp::resolver resolver(ioc);
    beast::tcp_stream stream(ioc);
    stream.expires_after(std::chrono::milliseconds(config_.request_timeout_ms));

    auto const results =
        resolver.resolve(config_.imds_host, std::to_string(config_.imds_port));
    stream.connect(results);

    http::request<http::string_body> req{http::verb::get, target, 11};
    req.set(http::field::host, config_.imds_host);
    req.set(http::field::user_agent, BOOST_BEAST_VERSION_STRING);
    // IMDS requires this header to mitigate SSRF attacks.
    req.set("Metadata", "true");

    http::write(stream, req);

    beast::flat_buffer buffer;
    http::response<http::string_body> res;
    http::read(stream, buffer, res);

    beast::error_code ec;
    stream.socket().shutdown(tcp::socket::shutdown_both, ec);

    if (res.result() != http::status::ok) {
      return Status::RedisError(
          absl::StrCat("Entra IMDS token request returned HTTP status ",
                       res.result_int(),
                       ". Response: ",
                       res.body()));
    }
    *response_body = res.body();
  } catch (const std::exception &e) {
    return Status::RedisError(
        absl::StrCat("Entra IMDS token request failed: ", e.what()));
  }
  return Status::OK();
}

Status RedisEntraTokenProvider::FetchToken(EntraToken *token) {
  std::string response_body;
  RAY_RETURN_NOT_OK(FetchTokenResponse(&response_body));

  std::string access_token;
  int64_t expiry_unix_s = 0;
  RAY_RETURN_NOT_OK(ParseImdsTokenResponse(response_body, &access_token, &expiry_unix_s));

  std::string username = config_.username_override;
  if (username.empty()) {
    RAY_RETURN_NOT_OK(ExtractOidFromJwt(access_token, &username));
  }

  token->access_token = std::move(access_token);
  token->username = std::move(username);
  token->expiry_unix_s = expiry_unix_s;
  return Status::OK();
}

}  // namespace ray::gcs
