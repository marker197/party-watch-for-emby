/* Shared "current user" selection for every page with a #userSelect dropdown.
 * The choice is stored per browser (localStorage) and re-applied on each page.
 */
(function () {
  var KEY = 'suite_current_user_id';

  function read() {
    try {
      var v = parseInt(localStorage.getItem(KEY), 10);
      return isNaN(v) ? null : v;
    } catch (e) { return null; }
  }

  function write(id) {
    try {
      var v = parseInt(id, 10);
      if (!isNaN(v)) localStorage.setItem(KEY, String(v));
    } catch (e) { /* storage unavailable - selection just won't carry over */ }
  }

  // Choose a user from a list of {id, linked, simkl_username, ...}.
  // Saved choice wins (if still present), then a Simkl-linked user, then first.
  function pick(users) {
    if (!users || !users.length) return null;
    var saved = read();
    if (saved !== null) {
      for (var i = 0; i < users.length; i++) {
        if (users[i].id === saved) return users[i];
      }
    }
    for (var j = 0; j < users.length; j++) {
      if (users[j].linked && users[j].simkl_username) return users[j];
    }
    for (var k = 0; k < users.length; k++) {
      if (users[k].linked) return users[k];
    }
    return users[0];
  }

  // For pages with no dropdown: resolve the id to use (saved, else best linked user).
  function resolve() {
    return fetch('/auth/users')
      .then(function (r) { return r.json(); })
      .then(function (users) {
        var p = Array.isArray(users) ? pick(users) : null;
        return p ? p.id : null;
      })
      .catch(function () { return read(); });
  }

  // Remember whatever the person picks in any #userSelect dropdown.
  document.addEventListener('change', function (e) {
    var t = e.target;
    if (t && t.id === 'userSelect' && t.value) write(t.value);
  });

  window.SuiteUser = { get: read, set: write, pick: pick, resolve: resolve };
})();
