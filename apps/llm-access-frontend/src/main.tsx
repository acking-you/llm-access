import React from "react";
import { createRoot } from "react-dom/client";
import "@fontsource-variable/public-sans";
import { ConsoleApp } from "./console/ConsoleApp";
import { initTheme } from "./theme";
import "./styles.css";
import "./console/console.css";

initTheme();

createRoot(document.getElementById("root")!).render(
  <React.StrictMode>
    <ConsoleApp />
  </React.StrictMode>,
);
