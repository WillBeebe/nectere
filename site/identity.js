/* Nectere homepage: the break-even line and the empty-seats question. No storage, no network. */
(function () {
  "use strict";

  /* Stay warm, or switch models? */
  var EVEN = 45;
  var work = document.getElementById("work-left");
  var run = document.getElementById("route-run");
  var say = document.getElementById("route-say");

  function route() {
    var left = Number(work.value);
    var end = 360 + left * 5.6;
    var jump = left > EVEN;
    run.setAttribute("d", jump ? "M0 48H380C430 48 430 128 480 128H" + end : "M0 48H" + end);
    say.textContent = jump
      ? "Plenty. The switch pays for itself, so the work moves to the smaller model in one jump."
      : "Not much. Keeping the warm cache costs less, so the work stays where it is.";
    work.setAttribute("aria-valuetext", left + " of 100, " + (jump ? "switch" : "stay warm"));
  }
  if (work && run && say) {
    work.addEventListener("input", route);
    route();
  }

  /* Sixty empty seats. The numbers and answers are the golden cases in
     internal/turnloop/contract/testdata/golden/five_plus_sixty.json. */
  var CASES = [
    { working: 65, act: ["workforce", "resources"], blocked: [],
      why: "Sixty tasks are ready and they all fit, so one decision fills every seat." },
    { working: 30, act: ["workforce", "verification"], blocked: [],
      why: "There are 24 tasks, five already under way, and 6 reviews. It starts 25 agents and says why the other 35 seats stay empty." },
    { working: 5, act: [], blocked: [],
      why: "Each task waits for the one before it. More agents would only sit there, so the team stays at five." },
    { working: 17, act: ["workforce"], blocked: ["resources"],
      why: "Memory fits twelve more, so twelve start. It names memory as the reason and looks again when some is freed." },
    { working: 65, act: ["workforce", "resources"], blocked: [],
      why: "Both turns are read, and the sixty seats are filled once. Nobody is started twice." }
  ];
  var seats = document.querySelectorAll(".seats path");
  var count = document.getElementById("seat-count");
  var why = document.getElementById("seat-why");
  var asks = document.querySelectorAll("[data-ask]");

  function choose(index) {
    var item = CASES[index];
    seats.forEach(function (seat, i) {
      seat.style.transitionDelay = Math.abs(i - 5) * 6 + "ms";
      seat.classList.toggle("on", i < item.working);
      seat.classList.toggle("off", i >= item.working);
    });
    count.textContent = item.working;
    why.textContent = item.why;
    asks.forEach(function (row) {
      var name = row.getAttribute("data-ask");
      var act = item.act.indexOf(name) >= 0, blocked = item.blocked.indexOf(name) >= 0;
      row.className = act ? "act" : blocked ? "blocked" : "";
      row.querySelector("dd").textContent = act ? "Change it" : blocked ? "Can\u2019t yet" : "Leave it";
    });
  }
  document.querySelectorAll('input[name="case"]').forEach(function (input) {
    input.addEventListener("change", function () { if (input.checked) choose(Number(input.value)); });
    if (input.checked) choose(Number(input.value));
  });
})();
