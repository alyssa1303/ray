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

#include <chrono>
#include <string>

#include "gtest/gtest.h"

namespace ray::gcs {

// A JWT whose payload is {"oid":"11111111-2222-3333-4444-555555555555",...}.
// The signature is arbitrary; ExtractOidFromJwt does not verify signatures.
constexpr char kSampleJwt[] =
    "eyJhbGciOiAiUlMyNTYiLCAidHlwIjogIkpXVCJ9."
    "eyJvaWQiOiAiMTExMTExMTEtMjIyMi0zMzMzLTQ0NDQtNTU1NTU1NTU1NTU1IiwgImF1ZCI6ICJodHRwczo"
    "vL3JlZGlzLmF6dXJlLmNvbSJ9.ZmFrZXNpZ25hdHVyZQ";

TEST(RedisEntraTokenProviderTest, ExtractOidFromValidJwt) {
  std::string oid;
  ASSERT_TRUE(ExtractOidFromJwt(kSampleJwt, &oid).ok());
  EXPECT_EQ(oid, "11111111-2222-3333-4444-555555555555");
}

TEST(RedisEntraTokenProviderTest, ExtractOidFromMalformedJwt) {
  std::string oid;
  // Not enough segments.
  EXPECT_FALSE(ExtractOidFromJwt("only-one-segment", &oid).ok());
  // Payload without an oid claim.
  // base64url of {"sub":"foo"} -> eyJzdWIiOiJmb28ifQ
  EXPECT_FALSE(ExtractOidFromJwt("header.eyJzdWIiOiJmb28ifQ.sig", &oid).ok());
}

TEST(RedisEntraTokenProviderTest, ParseImdsTokenResponseWithExpiresOn) {
  const std::string body = R"({
    "access_token": "the-token",
    "expires_on": "1893456000",
    "expires_in": "3600",
    "token_type": "Bearer",
    "resource": "https://redis.azure.com"
  })";
  std::string token;
  int64_t expiry = 0;
  ASSERT_TRUE(ParseImdsTokenResponse(body, &token, &expiry).ok());
  EXPECT_EQ(token, "the-token");
  EXPECT_EQ(expiry, 1893456000);
}

TEST(RedisEntraTokenProviderTest, ParseImdsTokenResponseFallsBackToExpiresIn) {
  const std::string body = R"({
    "access_token": "the-token",
    "expires_in": "3600"
  })";
  std::string token;
  int64_t expiry = 0;
  const int64_t now = std::chrono::duration_cast<std::chrono::seconds>(
                          std::chrono::system_clock::now().time_since_epoch())
                          .count();
  ASSERT_TRUE(ParseImdsTokenResponse(body, &token, &expiry).ok());
  EXPECT_EQ(token, "the-token");
  // Expiry should be roughly now + 3600s; allow generous slack for test timing.
  EXPECT_GE(expiry, now + 3600 - 60);
  EXPECT_LE(expiry, now + 3600 + 60);
}

TEST(RedisEntraTokenProviderTest, ParseImdsTokenResponseRejectsMissingToken) {
  std::string token;
  int64_t expiry = 0;
  EXPECT_FALSE(ParseImdsTokenResponse(R"({"expires_on":"123"})", &token, &expiry).ok());
  EXPECT_FALSE(ParseImdsTokenResponse("not json", &token, &expiry).ok());
}

TEST(RedisEntraTokenProviderTest, ParseImdsTokenResponseRejectsMissingExpiry) {
  std::string token;
  int64_t expiry = 0;
  EXPECT_FALSE(
      ParseImdsTokenResponse(R"({"access_token":"the-token"})", &token, &expiry).ok());
}

namespace {

// Token provider that returns a canned IMDS response instead of hitting the
// network, so FetchToken can be exercised end-to-end.
class FakeEntraTokenProvider : public RedisEntraTokenProvider {
 public:
  FakeEntraTokenProvider(RedisEntraTokenProviderConfig config, std::string response)
      : RedisEntraTokenProvider(std::move(config)), response_(std::move(response)) {}

 protected:
  Status FetchTokenResponse(std::string *response_body) override {
    *response_body = response_;
    return Status::OK();
  }

 private:
  std::string response_;
};

}  // namespace

TEST(RedisEntraTokenProviderTest, FetchTokenDerivesUsernameFromOid) {
  RedisEntraTokenProviderConfig config;
  const std::string body = std::string(R"({"access_token":")") + kSampleJwt +
                           R"(","expires_on":"1893456000"})";
  FakeEntraTokenProvider provider(config, body);

  EntraToken token;
  ASSERT_TRUE(provider.FetchToken(&token).ok());
  EXPECT_EQ(token.access_token, kSampleJwt);
  EXPECT_EQ(token.username, "11111111-2222-3333-4444-555555555555");
  EXPECT_EQ(token.expiry_unix_s, 1893456000);
}

TEST(RedisEntraTokenProviderTest, FetchTokenHonorsUsernameOverride) {
  RedisEntraTokenProviderConfig config;
  config.username_override = "explicit-user";
  const std::string body = std::string(R"({"access_token":")") + kSampleJwt +
                           R"(","expires_on":"1893456000"})";
  FakeEntraTokenProvider provider(config, body);

  EntraToken token;
  ASSERT_TRUE(provider.FetchToken(&token).ok());
  EXPECT_EQ(token.username, "explicit-user");
}

}  // namespace ray::gcs

int main(int argc, char **argv) {
  ::testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
