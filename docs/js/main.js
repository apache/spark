/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

/* global $ */

/* Custom JavaScript code in the MarkDown docs */

// Enable language-specific code tabs

function codeTabs() {
  var counter = 0;
  var langImages = {
    "scala": "img/scala-sm.png",
    "python": "img/python-sm.png",
    "java": "img/java-sm.png"
  };
  $("div.codetabs").each(function() {
    $(this).addClass("tab-content");

    // Insert the tab bar
    var tabBar = $('<ul class="nav nav-tabs mb-3" data-tabs="tabs" role="tablist"></ul>');
    $(this).before(tabBar);

    // Add each code sample to the tab bar:
    var codeSamples = $(this).children("div");
    codeSamples.each(function(idx) {

      // The code becomes a tab-pane.
      $(this).addClass("tab-pane");
      $(this).attr("role", "tabpanel");

      var lang = $(this).data("lang");
      var image = $(this).data("image");
      var notabs = $(this).data("notabs");

      // Generating the labels
      var capitalizedLang = lang.substr(0, 1).toUpperCase() + lang.substr(1);
      var id = "tab_" + lang + "_" + counter;
      $(this).attr("id", id);
      var buttonLabel = "";
      if (image != null && langImages[lang]) {
        buttonLabel = "<img src='" +langImages[lang] + "' alt='" + capitalizedLang + "' />";
      } else if (notabs == null) {
        buttonLabel = "<b>" + capitalizedLang + "</b>";
      } else {
        buttonLabel = ""
      }

      // Add the link to the tab
      var active = "";
      if (idx == 0) {
        active = "active ";
        $(this).addClass("active");
      }

      tabBar.append(
        '<li class="nav-item"><button class="' +
        active + 'nav-link tab_' + lang + '" data-bs-target="#' +
        id + '" data-tab-lang="tab_' + lang + '" data-bs-toggle="tab">' +
        buttonLabel + '</button></li>'
      );
    });
    counter++;
  });
  $("ul.nav-tabs button").click(function (e) {
    // Toggling a tab should switch all tabs corresponding to the same language
    // while retaining the scroll position
    e.preventDefault();
    var scrollOffset = $(this).offset().top - $(document).scrollTop();
    $("." + $(this).attr('data-tab-lang')).tab('show');
    window.scrollTo({ top: $(this).offset().top - scrollOffset, behavior: "instant" });
  });
}


// Populate the docs version switcher dropdown from spark-website's /static/versions.json.
// Falls back cleanly to the static menu items when offline, under file://, or on standalone builds.
function populateVersionSwitcher() {
  const menu = document.getElementById("docs-version-menu");
  if (!menu || typeof window.fetch !== "function") {
    return;
  }
  if (window.location.protocol !== "http:" && window.location.protocol !== "https:") {
    return;
  }
  const websiteUrl = (menu.getAttribute("data-website-url") || "").replace(/\/+$/, "");
  const versionsUrl = menu.getAttribute("data-versions-url");
  const currentVersion = menu.getAttribute("data-current-version") || "";
  const divider = menu.querySelector(".dropdown-divider");
  if (!versionsUrl || !divider) {
    return;
  }

  function parseSemver(version) {
    const match = /^(\d+)\.(\d+)\.(\d+)$/.exec(version);
    if (!match) {
      return null;
    }
    return {
      major: parseInt(match[1], 10),
      minor: parseInt(match[2], 10),
      patch: parseInt(match[3], 10)
    };
  }

  function docsRootUrl(entry) {
    const url = typeof entry.url === "string" ? entry.url : "";
    if (url.startsWith("https://spark.apache.org/docs/")) {
      return websiteUrl + "/docs/" + encodeURIComponent(entry.version) + "/";
    }
    if (url.startsWith("https://archive.apache.org/dist/spark/docs/") && url.endsWith("/api/python/")) {
      return url.slice(0, -"api/python/".length);
    }
    return null;
  }

  window.fetch(versionsUrl)
    .then(function(response) {
      if (!response.ok) {
        throw new Error("Failed to fetch versions.json: " + response.status);
      }
      return response.json();
    })
    .then(function(entries) {
      if (!Array.isArray(entries)) {
        return;
      }
      const latestByMinor = new Map();
      entries.forEach(function(entry) {
        if (!entry || typeof entry.version !== "string") {
          return;
        }
        const parsed = parseSemver(entry.version);
        const href = docsRootUrl(entry);
        if (!parsed || !href) {
          return;
        }
        const minorKey = parsed.major + "." + parsed.minor;
        const existing = latestByMinor.get(minorKey);
        if (!existing || parsed.patch > existing.parsed.patch) {
          latestByMinor.set(minorKey, {
            version: entry.version,
            href: href,
            parsed: parsed
          });
        }
      });

      const topVersions = Array.from(latestByMinor.values())
        .sort(function(a, b) {
          if (b.parsed.major !== a.parsed.major) {
            return b.parsed.major - a.parsed.major;
          }
          if (b.parsed.minor !== a.parsed.minor) {
            return b.parsed.minor - a.parsed.minor;
          }
          return b.parsed.patch - a.parsed.patch;
        })
        .slice(0, 5);

      const fragment = document.createDocumentFragment();
      topVersions.forEach(function(item) {
        const link = document.createElement("a");
        link.className = "dropdown-item";
        link.href = item.href;
        link.textContent = item.version;
        if (item.version === currentVersion) {
          link.classList.add("active");
          link.setAttribute("aria-current", "page");
        }
        fragment.appendChild(link);
      });
      menu.insertBefore(fragment, divider);
    })
    .catch(function() {
      // Leave static fallback links in place when versions.json is unavailable.
    });
}


$(function() {
  codeTabs();
  populateVersionSwitcher();

  // Keep the global and docs mobile collapse menus mutually exclusive,
  // and close them when the version switcher opens so they don't cover it.
  const $globalCollapse = $("#globalNavbarCollapse");
  const $docsCollapse = $("#docsNavbarCollapse");
  $globalCollapse.on("show.bs.collapse", function() {
    if ($docsCollapse.hasClass("show")) {
      $docsCollapse.collapse("hide");
    }
  });
  $docsCollapse.on("show.bs.collapse", function() {
    if ($globalCollapse.hasClass("show")) {
      $globalCollapse.collapse("hide");
    }
  });
  $(".docs-version-dropdown").on("show.bs.dropdown", function() {
    if ($globalCollapse.hasClass("show")) {
      $globalCollapse.collapse("hide");
    }
    if ($docsCollapse.hasClass("show")) {
      $docsCollapse.collapse("hide");
    }
  });
});
