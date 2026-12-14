export function MarketScene() {
  return (
    <svg
      className="market-scene"
      viewBox="0 0 640 360"
      role="img"
      aria-label="A rising stock chart above a colorful city and rolling green hills"
    >
      <rect x="20" y="24" width="600" height="312" rx="34" fill="var(--color-market-sky)" />
      <circle className="scene-sun" cx="500" cy="94" r="44" fill="var(--color-market-sun)" />
      <path d="M56 96c0-12 10-22 22-22 8 0 15 4 19 11 4-10 14-16 25-16 15 0 27 12 27 27H56Z" fill="var(--color-market-cloud)" />
      <path d="M382 142c0-10 8-18 18-18 7 0 12 3 16 9 4-8 12-13 21-13 13 0 23 10 23 22h-78Z" fill="var(--color-market-cloud)" />
      <path d="M20 253c78-64 159-49 225-1 67-70 151-78 235-17 47-34 90-35 140-13v114H20V253Z" fill="var(--color-market-hill-back)" />
      <path d="M20 286c86-43 162-37 233 5 80-47 158-42 230 1 43-27 88-29 137-3v47H20v-50Z" fill="var(--color-market-hill)" />
      <g className="scene-city" fill="var(--color-market-building)">
        <path d="M132 202h46v86h-46z" />
        <path d="M188 174h55v113h-55z" />
        <path d="M255 212h38v76h-38z" />
        <path d="M307 187h48v101h-48z" />
        <path d="M368 222h37v66h-37z" />
      </g>
      <g fill="var(--color-market-window)">
        <path d="M144 214h9v12h-9zm18 0h9v12h-9zm-18 22h9v12h-9zm18 0h9v12h-9z" />
        <path d="M201 188h10v13h-10zm20 0h10v13h-10zm-20 23h10v13h-10zm20 0h10v13h-10zm-20 23h10v13h-10zm20 0h10v13h-10z" />
        <path d="M266 224h9v12h-9zm16 0h9v12h-9zm-16 21h9v12h-9zm16 0h9v12h-9z" />
        <path d="M319 201h10v13h-10zm18 0h10v13h-10zm-18 24h10v13h-10zm18 0h10v13h-10zm-18 24h10v13h-10zm18 0h10v13h-10z" />
        <path d="M379 234h9v12h-9zm16 0h9v12h-9zm-16 20h9v12h-9z" />
      </g>
      <path d="m76 223 73-43 61 19 79-68 55 17 89-79 51 24" fill="none" stroke="var(--color-market-line)" strokeWidth="9" strokeLinecap="round" strokeLinejoin="round" />
      <path d="m464 88 22 5-3-23" fill="none" stroke="var(--color-market-line)" strokeWidth="9" strokeLinecap="round" strokeLinejoin="round" />
      <circle className="scene-star scene-star-one" cx="98" cy="144" r="7" fill="var(--color-market-sun)" />
      <circle className="scene-star scene-star-two" cx="555" cy="172" r="6" fill="var(--color-blue)" />
      <circle className="scene-star scene-star-three" cx="332" cy="93" r="5" fill="var(--color-accent)" />
    </svg>
  );
}
